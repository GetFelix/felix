//! Opening an authenticated stream, and the capability negotiation that
//! rides on it.

use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use bytes::BytesMut;
use felix_transport::QuicConnection;
use felix_wire::Message;
use quinn::{RecvStream, SendStream};
use tracing::debug;

use crate::auth::TokenProvider;
use crate::error::{AuthError, AuthErrorKind, BrokerError, token_failure};
use crate::frame_io::{read_message_with_limit, write_message};

/// How long a broker may take to answer an `Auth`. As for a publish's answer,
/// this is a backstop for a broker that keeps the connection alive and answers
/// nothing at all.
#[cfg(not(test))]
const AUTH_WAIT: Duration = Duration::from_secs(30);
#[cfg(test)]
const AUTH_WAIT: Duration = Duration::from_secs(3);

/// The tenant and token source every stream authenticates with.
pub(crate) struct Credentials {
    tenant_id: String,
    tokens: Arc<dyn TokenProvider>,
    /// The feature bits offered in `Auth`.
    features: u32,
    /// The frame-flag bits offered in `Auth`.
    flags: u16,
    /// The extension bits of the frame flags offered in `Auth`.
    flags_ext: u32,
}

impl Credentials {
    pub(crate) fn new(tenant_id: String, tokens: Arc<dyn TokenProvider>) -> Self {
        Self {
            tenant_id,
            tokens,
            // Each costs something on every exchange it changes, so it is
            // offered only when the application asks.
            features: felix_wire::KNOWN_FEATURES
                & !felix_wire::FEATURE_ACK_ON_COMMIT
                & !felix_wire::FEATURE_GROUP_PUBLISHER
                & !felix_wire::FEATURE_RECORD_TIMESTAMPS,
            flags: felix_wire::KNOWN_FLAGS
                & !felix_wire::FLAG_EVENT_BATCH_PUBLISHER
                & !felix_wire::FLAG_EVENT_BATCH_TIMESTAMPS,
            // Every 0.8 broker answers these, and one that does not is refused.
            flags_ext: felix_wire::BROKER_BASELINE_FLAGS_EXT,
        }
    }

    /// Ask the token source for the current token, so a later stream open
    /// finds it held. Bounded by [`FETCH_TIMEOUT`](crate::FETCH_TIMEOUT).
    pub(crate) async fn fetch(&self) -> Result<()> {
        crate::client::fetch_from(self.tokens.as_ref()).await
    }

    /// See [`TokenProvider::bounds_its_own_fetch`].
    pub(crate) fn bounds_its_own_fetch(&self) -> bool {
        self.tokens.bounds_its_own_fetch()
    }

    /// The same offers, authenticating as a different principal.
    pub(crate) fn for_identity(&self, tenant_id: String, tokens: Arc<dyn TokenProvider>) -> Self {
        Self {
            tenant_id,
            tokens,
            features: self.features,
            flags: self.flags,
            flags_ext: self.flags_ext,
        }
    }

    /// Also offer record headers. See [`felix_wire::EXT_RECORD_HEADERS`].
    pub(crate) fn with_record_headers(mut self, record_headers: bool) -> Self {
        if record_headers {
            self.flags_ext |= felix_wire::EXT_RECORD_HEADERS;
        }
        self
    }

    /// Also ask for each record's append time. See
    /// [`felix_wire::FLAG_EVENT_BATCH_TIMESTAMPS`].
    pub(crate) fn with_timestamps(mut self, timestamps: bool) -> Self {
        if timestamps {
            self.features |= felix_wire::FEATURE_RECORD_TIMESTAMPS;
            self.flags |= felix_wire::FLAG_EVENT_BATCH_TIMESTAMPS;
        }
        self
    }

    /// Also ask to be told who published each event. See
    /// [`felix_wire::FLAG_EVENT_BATCH_PUBLISHER`].
    pub(crate) fn with_publishers(mut self, publishers: bool) -> Self {
        if publishers {
            self.features |= felix_wire::FEATURE_GROUP_PUBLISHER;
            self.flags |= felix_wire::FLAG_EVENT_BATCH_PUBLISHER;
        }
        self
    }

    /// Also ask for acknowledgements after the write. See
    /// [`felix_wire::FEATURE_ACK_ON_COMMIT`].
    pub(crate) fn with_ack_on_commit(mut self, ack_on_commit: bool) -> Self {
        if ack_on_commit {
            self.features |= felix_wire::FEATURE_ACK_ON_COMMIT;
        }
        self
    }

    /// The token the next stream authenticates with.
    pub(crate) async fn current_token(&self) -> Result<String> {
        self.tokens.token().await.map_err(token_failure)
    }

    /// Authenticate `first`, a stream just opened on `connection`, with
    /// `token`, from [`Credentials::current_token`].
    ///
    /// Also returns the token the broker accepted, which is not `token` after
    /// a retry.
    ///
    /// If the broker refuses the token and the provider has a different one,
    /// retry once on a new stream (the broker closes a stream after a failed
    /// auth). This catches a token that expired earlier than `exp` suggested,
    /// e.g. from clock skew.
    pub(crate) async fn open(
        &self,
        connection: &QuicConnection,
        first: (SendStream, RecvStream),
        token: String,
        max_frame_bytes: usize,
    ) -> Result<(SendStream, RecvStream, Negotiated, String)> {
        let mut token = token;
        let mut retried = false;
        let mut next = Some(first);
        loop {
            let (mut send, mut recv) = match next.take() {
                Some(pair) => pair,
                None => connection.open_bi().await?,
            };
            match authenticate_stream(
                &mut send,
                &mut recv,
                &self.tenant_id,
                &token,
                felix_wire::offer_flags(self.flags, self.flags_ext),
                self.features,
                max_frame_bytes,
            )
            .await
            {
                Ok(negotiated) => return Ok((send, recv, negotiated, token)),
                Err(err) if !retried && is_auth_refusal(&err) => {
                    self.tokens.invalidate(&token);
                    let fresh = self.tokens.token().await.map_err(token_failure)?;
                    if fresh == token {
                        return Err(err);
                    }
                    debug!("auth refused; retrying with a fresh token");
                    token = fresh;
                    retried = true;
                }
                Err(err) => return Err(err),
            }
        }
    }
}

/// What one authenticated stream agreed with the broker.
#[derive(Debug, Clone)]
pub(crate) struct Negotiated {
    /// Frame-flag bits: how payloads may be laid out.
    pub(crate) server_flags: u16,
    /// Feature bits: which optional requests the broker implements.
    pub(crate) server_features: u32,
    /// The extended feature word, counted only behind the marker bit.
    pub(crate) server_features_hi: u32,
    /// The extension bits of the frame flags, counted only behind
    /// `FLAG_EXTENDED`.
    pub(crate) server_flags_ext: u32,
    /// Every port the broker's client-facing listeners are bound to, when it
    /// reported more than one. Empty otherwise, which is the same instruction:
    /// keep using the address already dialled.
    pub(crate) listener_ports: Vec<u16>,
    /// How many acknowledged publishes the connection may have unanswered,
    /// with answers in request order. `0` when the broker does not pipeline.
    pub(crate) publish_window: u32,
}

/// Authenticate a stream and negotiate capabilities.
///
/// Returns what the broker agreed to: its frame-flag and feature bits, and its
/// listener ports. Negotiation rides on the auth handshake because that is
/// already the first round trip on every stream, so it costs no extra latency.
///
/// A broker that does not advertise the 0.8 baseline is refused here, so
/// nothing past the handshake checks for a baseline bit.
async fn authenticate_stream(
    send: &mut SendStream,
    recv: &mut RecvStream,
    tenant_id: &str,
    token: &str,
    (flags, flags_ext): (u16, Option<u32>),
    features: u32,
    max_frame_bytes: usize,
) -> Result<Negotiated> {
    let (features, features_hi) =
        felix_wire::offer_features(features, felix_wire::KNOWN_FEATURES_HI);
    write_message(
        send,
        Message::Auth {
            tenant_id: tenant_id.to_string(),
            token: token.to_string(),
            client_flags: Some(flags),
            client_features: Some(features),
            client_features_hi: features_hi,
            client_flags_ext: flags_ext,
        },
    )
    .await
    .context("send auth")?;
    let mut scratch = BytesMut::with_capacity(64 * 1024);
    let answer = read_message_with_limit(recv, &mut scratch, max_frame_bytes);
    let answer = tokio::time::timeout(AUTH_WAIT, answer)
        .await
        .with_context(|| format!("no answer to auth within {AUTH_WAIT:?}"))?;
    match answer? {
        Some(Message::AuthOk {
            server_flags,
            server_features,
            server_features_hi,
            server_flags_ext,
            listener_ports,
            publish_window,
        }) => {
            let missing = felix_wire::broker_missing_baseline(
                server_flags,
                server_features,
                server_features_hi,
                server_flags_ext,
            );
            if missing != (0, 0, 0, 0) {
                let (flags, features, features_hi, flags_ext) = missing;
                return Err(anyhow::anyhow!(
                    "broker does not advertise the 0.8 baseline: missing flags {flags:#06x}, \
                     features {features:#010x}, features_hi {features_hi:#010x}, \
                     flags_ext {flags_ext:#010x}"
                ));
            }
            Ok(Negotiated {
                server_flags,
                server_features: server_features.unwrap_or(0),
                server_features_hi: felix_wire::peer_features_hi(
                    server_features.unwrap_or(0),
                    server_features_hi,
                ),
                server_flags_ext: felix_wire::peer_flags_ext(server_flags, server_flags_ext),
                listener_ports: listener_ports.unwrap_or_default(),
                // Only meaningful with the feature bit; a window without it would
                // be a broker promising an order it never agreed to.
                publish_window: publish_window
                    .filter(|_| {
                        felix_wire::supports_feature(
                            server_features.unwrap_or(0),
                            felix_wire::FEATURE_PUBLISH_PIPELINE,
                        )
                    })
                    .unwrap_or(0),
            })
        }
        Some(Message::Error {
            message,
            code: Some(code),
            retry,
            detail,
        }) => {
            // Only a refusal of the credential is an auth error; a draining or
            // overloaded broker is retried elsewhere like any coded refusal.
            let credential = refuses_credential(&code);
            let err =
                crate::error::refused("auth rejected", message.clone(), Some(code), retry, detail);
            Err(if credential {
                err.context(AuthError::refused(message))
            } else {
                err
            })
        }
        Some(Message::Error { message, .. }) => Err(AuthError::refused(message).into()),
        Some(other) => Err(anyhow::anyhow!("unexpected auth response: {other:?}")),
        None => Err(anyhow::anyhow!("auth response missing")),
    }
}

/// Whether `code`, answering an `auth`, is about the token presented.
fn refuses_credential(code: &felix_wire::ErrorCode) -> bool {
    use felix_wire::ErrorCode;
    matches!(
        code,
        ErrorCode::Unauthenticated | ErrorCode::Forbidden | ErrorCode::Revoked
    )
}

/// The broker refused the credential, in the sense the bindings report as an
/// auth failure: an unauthenticated, forbidden or revoked code, or no code at
/// all.
/// Overloaded and draining refusals say nothing about the token, so they
/// neither count as auth failures nor invalidate it (which costs a provider
/// call, a refresh-token rotation, per broker).
pub(crate) fn is_auth_refusal(err: &anyhow::Error) -> bool {
    let refused = err
        .downcast_ref::<AuthError>()
        .is_some_and(|a| a.kind == AuthErrorKind::Refused);
    if !refused {
        return false;
    }
    match err.chain().find_map(|e| e.downcast_ref::<BrokerError>()) {
        Some(broker) => refuses_credential(&broker.code),
        None => true,
    }
}

#[cfg(test)]
mod tests;
