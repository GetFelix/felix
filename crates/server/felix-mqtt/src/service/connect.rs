//! `CONNECT`: the first packet, and the only one accepted before the client has
//! proved who it is.

use std::time::Duration;

use felix_mqtt_wire::{ConnAck, Connect, Packet, Properties, QoS, ReasonCode, Utf8, Version, Will};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite};
use tokio::time::{Instant, timeout_at};
use tokio_util::sync::CancellationToken;

use super::Shared;
use super::connection::{Connection, End};
use super::publish::{RecordError, build_record};
use crate::auth::{AuthError, Principal};
use crate::settings::Settings;
use crate::topic::check_topic_name;

/// A connection that got past `CONNECT`.
pub(super) struct Session {
    pub(super) version: Version,
    /// How long the client may be silent, before the grace is added.
    pub(super) keep_alive: Duration,
    pub(super) principal: Principal,
    /// The producer id every write on this connection is made under.
    pub(super) producer_id: u64,
    /// Whether the client allows reason strings on acknowledgements (5.0
    /// `Request Problem Information`).
    pub(super) reason_strings: bool,
    /// Most QoS 1 messages sent to the client unacknowledged: the lower of its
    /// `Receive Maximum` and the listener's own limit.
    pub(super) receive_maximum: u16,
    /// The largest packet the client accepts (5.0 `Maximum Packet Size`).
    pub(super) client_max_packet: Option<u32>,
    /// The validated Will Message to publish on abnormal disconnect (or 5.0
    /// `DISCONNECT` with `DisconnectWithWillMessage`). Cleared on a normal
    /// `DISCONNECT`.
    pub(super) will: Option<Will>,
}

impl<S: AsyncRead + AsyncWrite + Unpin + Send> Connection<S> {
    /// Read `CONNECT`, check the credential, and answer with `CONNACK`.
    pub(super) async fn accept(
        &mut self,
        shared: &Shared,
        peer_certs: &[Vec<u8>],
        shutdown: &CancellationToken,
    ) -> Result<Session, End> {
        let deadline = Instant::now() + shared.settings.auth_timeout;
        let connect = self
            .read_connect(&shared.settings, deadline, shutdown)
            .await?;
        let version = connect.version;
        self.version = Some(version);

        // Shutdown cuts the check short, so a stalled control plane cannot
        // hold a drain open.
        let checked = tokio::select! {
            biased;
            _ = shutdown.cancelled() => {
                return Err(End::Disconnect(ReasonCode::ServerShuttingDown, None));
            }
            checked = timeout_at(deadline, self.authenticate(shared, &connect, peer_certs)) => checked,
        };
        let principal = match checked {
            Ok(Ok(principal)) => principal,
            Ok(Err((reason, metric))) => return self.reject(reason, metric),
            // A DISCONNECT may not precede the CONNACK, so a 5.0 client is
            // answered with one.
            Err(_) => return self.reject(ReasonCode::ServerUnavailable, "auth_timeout"),
        };
        // On a cluster of more than one broker a publish for a shard another
        // broker leads is forwarded with the connection's token, and the
        // owner checks it again. Without one the publish would be refused
        // later and a 3.1.1 connection dropped, so refuse it here instead.
        // Not authorized rather than unavailable: retrying will not help.
        if principal.credential().is_none() && shared.writes.may_forward() {
            tracing::warn!(
                tenant = principal.tenant_id(),
                "mqtt connection refused: it has no credential to forward to a shard's \
                 owner on another broker; connect with a tenant token",
            );
            return self.reject_with(
                ReasonCode::NotAuthorized,
                "credential_required",
                Some(CREDENTIAL_REQUIRED),
            );
        }
        // Validate any Will Message up front so an unsupported QoS/retain,
        // unmounted topic, missing publish grant, reserved header, or oversized
        // record fails honestly at CONNECT rather than silently at disconnect.
        // For clean sessions (session_expiry_interval == 0), MQTT 5.0 §3.1.3.2.2
        // publishes the will at min(will_delay_interval, session_expiry_interval)
        // = 0, so any will_delay_interval fires immediately on abnormal close.
        if let Some(will) = &connect.will
            && let Err((reason, metric)) = validate_will(shared, &principal, will)
        {
            return self.reject(reason, metric);
        }
        // 3.1.1 has no assigned identifier to hand back, so a client that
        // wants its session kept must name itself.
        if connect.client_id.is_empty() && !version_assigns_id(&connect) {
            return self.reject(ReasonCode::ClientIdentifierNotValid, "client_id_invalid");
        }

        let keep_alive = effective_keep_alive(&shared.settings, connect.keep_alive);
        let ack = connack(&shared.settings, &connect, keep_alive);
        let reason_strings = connect
            .properties
            .request_problem_information
            .unwrap_or(true);
        self.queue(&Packet::ConnAck(ack))?;
        self.flush().await?;
        tracing::debug!(tenant = principal.tenant_id(), "mqtt client connected");
        Ok(Session {
            version,
            keep_alive: Duration::from_secs(keep_alive.into()),
            principal,
            producer_id: shared.writes.new_producer_id(),
            reason_strings,
            client_max_packet: connect.properties.maximum_packet_size,
            receive_maximum: connect
                .properties
                .receive_maximum
                .map_or(shared.settings.max_inflight, |max| {
                    max.min(shared.settings.max_inflight)
                }),
            will: connect.will,
        })
    }

    async fn read_connect(
        &mut self,
        settings: &Settings,
        deadline: Instant,
        shutdown: &CancellationToken,
    ) -> Result<Connect, End> {
        let limits = settings.limits_before_connect();
        loop {
            match self.next_packet(None, &limits) {
                Ok(Some(Packet::Connect(connect))) => return Ok(connect),
                Ok(Some(_)) => {
                    return Err(End::Disconnect(
                        ReasonCode::ProtocolError,
                        Some("protocol_error"),
                    ));
                }
                Ok(None) => {}
                Err(end) => return Err(self.unsupported_version_reply(end)),
            }
            tokio::select! {
                biased;
                _ = shutdown.cancelled() => {
                    return Err(End::Disconnect(ReasonCode::ServerShuttingDown, None));
                }
                read = timeout_at(deadline, self.io.read_buf(&mut self.inbound)) => match read {
                    Err(_) => return Err(End::Close("auth_timeout")),
                    Ok(Ok(0) | Err(_)) => return Err(End::Gone),
                    Ok(Ok(_)) => {}
                },
            }
        }
    }

    /// A client that asks for a protocol level this listener lacks is told so
    /// in the one form every version understands, then closed.
    fn unsupported_version_reply(&mut self, end: End) -> End {
        if let End::Disconnect(ReasonCode::UnsupportedProtocolVersion, _) = end {
            let refusal = Packet::ConnAck(ConnAck {
                session_present: false,
                reason: ReasonCode::UnsupportedProtocolVersion,
                properties: Properties::default(),
            });
            let _ = self.queue(&refusal);
            return End::Close("unsupported_version");
        }
        end
    }

    /// The tenant and token in `CONNECT`, checked. Without credentials a
    /// connection is the anonymous tenant's, if the broker has one.
    async fn authenticate(
        &self,
        shared: &Shared,
        connect: &Connect,
        peer_certs: &[Vec<u8>],
    ) -> Result<Principal, (ReasonCode, &'static str)> {
        let (Some(tenant), password) = (&connect.username, &connect.password) else {
            // A password with no username is credentials, wrong ones, and is
            // not downgraded to anonymous.
            if connect.password.is_some() {
                return Err((ReasonCode::BadUserNameOrPassword, "auth_failed"));
            }
            let Some(tenant) = &shared.settings.anonymous_tenant else {
                return Err((ReasonCode::NotAuthorized, "auth_required"));
            };
            // A client certificate still bounds the connection.
            return match shared.auth.anonymous(tenant, peer_certs) {
                Ok(principal) => Ok(principal),
                Err(AuthError::Rejected(reason)) => {
                    tracing::debug!(reason = %reason, "mqtt anonymous client certificate refused");
                    Err((ReasonCode::NotAuthorized, "auth_failed"))
                }
                Err(AuthError::Unavailable) => {
                    Err((ReasonCode::ServerUnavailable, "auth_unavailable"))
                }
            };
        };
        let token = password
            .as_deref()
            .and_then(|bytes| std::str::from_utf8(bytes).ok())
            .filter(|token| !token.is_empty())
            .ok_or((ReasonCode::BadUserNameOrPassword, "auth_failed"))?;
        match shared
            .auth
            .authenticate(tenant.as_str(), token, peer_certs)
            .await
        {
            Ok(principal) => Ok(principal),
            Err(AuthError::Rejected(reason)) => {
                tracing::debug!(reason = %reason, "mqtt client failed to authenticate");
                Err((ReasonCode::BadUserNameOrPassword, "auth_failed"))
            }
            Err(AuthError::Unavailable) => Err((ReasonCode::ServerUnavailable, "auth_unavailable")),
        }
    }

    /// Refuse the `CONNECT` with a `CONNACK` and close.
    fn reject<T>(&mut self, reason: ReasonCode, metric: &'static str) -> Result<T, End> {
        self.reject_with(reason, metric, None)
    }

    /// [`Self::reject`], with a reason string for a 5.0 client. 3.1.1 has
    /// nowhere to put one, and when `reason` has no 3.1.1 `CONNACK` return
    /// code (MQTT 3.1.1 §3.2.2.3) the connection closes without a `CONNACK`.
    fn reject_with<T>(
        &mut self,
        reason: ReasonCode,
        metric: &'static str,
        reason_string: Option<&'static str>,
    ) -> Result<T, End> {
        if self.version == Some(Version::V311) && reason.to_v311_connack().is_none() {
            return Err(End::Close(metric));
        }
        let mut properties = Properties::default();
        if self.version == Some(Version::V5) {
            properties.reason_string = reason_string.and_then(|text| Utf8::new(text).ok());
        }
        self.queue(&Packet::ConnAck(ConnAck {
            session_present: false,
            reason,
            properties,
        }))?;
        Err(End::Close(metric))
    }
}

/// Check a `CONNECT`'s Will Message against the same rules as a `PUBLISH`.
fn validate_will(
    shared: &Shared,
    principal: &Principal,
    will: &Will,
) -> Result<(), (ReasonCode, &'static str)> {
    if will.qos == QoS::ExactlyOnce {
        return Err((ReasonCode::QosNotSupported, "qos2_unsupported"));
    }
    if will.retain {
        return Err((ReasonCode::RetainNotSupported, "retain_unsupported"));
    }
    let topic = will.topic.as_str();
    if check_topic_name(topic).is_err()
        || topic.len() > shared.settings.max_topic_bytes
        || topic.split('/').count() > shared.settings.max_topic_levels
    {
        return Err((ReasonCode::TopicNameInvalid, "invalid_topic_name"));
    }
    let Some(target) = shared.mounts.resolve(principal.tenant_id(), topic) else {
        return Err((ReasonCode::TopicNameInvalid, "unmounted"));
    };
    if !principal.may_publish(&target.namespace, &target.stream) {
        return Err((ReasonCode::NotAuthorized, "not_authorized"));
    }
    let record = match build_record(topic, will.qos, &will.properties, &will.payload) {
        Ok(record) => record,
        Err(RecordError::ReservedHeader) => {
            return Err((ReasonCode::ImplementationSpecificError, "reserved_header"));
        }
        Err(RecordError::Encode) => {
            return Err((ReasonCode::UnspecifiedError, "internal_error"));
        }
    };
    if record.payload.len() + record.headers.len() > shared.writes.max_record_bytes() {
        return Err((ReasonCode::PacketTooLarge, "record_too_large"));
    }
    Ok(())
}

/// Sent to a 5.0 client refused for having no credential to forward.
const CREDENTIAL_REQUIRED: &str = "this broker is in a cluster and forwards publishes with the client's token, or has not yet learned how many brokers it has; connect with a tenant token";

/// 5.0 hands back an identifier for an empty one; 3.1.1 may only when the
/// session is clean.
fn version_assigns_id(connect: &Connect) -> bool {
    connect.version == Version::V5 || connect.clean_start
}

/// The keepalive that is enforced. A client that asks for none, or for more
/// than the broker allows, gets the broker's longest, so a silent connection
/// cannot hold a slot forever.
fn effective_keep_alive(settings: &Settings, asked: u16) -> u16 {
    match asked {
        0 => settings.keepalive_max_secs,
        asked => asked.min(settings.keepalive_max_secs),
    }
}

fn connack(settings: &Settings, connect: &Connect, keep_alive: u16) -> ConnAck {
    let mut properties = Properties::default();
    if connect.version == Version::V5 {
        if keep_alive != connect.keep_alive {
            properties.server_keep_alive = Some(keep_alive);
        }
        if connect.client_id.is_empty() {
            let id = format!("felix-{}", uuid::Uuid::new_v4().simple());
            properties.assigned_client_identifier = Utf8::new(id).ok();
        }
        // Sessions do not outlive the connection yet.
        if connect
            .properties
            .session_expiry_interval
            .is_some_and(|secs| secs > 0)
        {
            properties.session_expiry_interval = Some(0);
        }
        properties.maximum_packet_size = Some(settings.max_packet_bytes);
        properties.receive_maximum = Some(settings.max_inflight);
        // QoS 2 comes with release marks in a later slice.
        properties.maximum_qos = Some(QoS::AtLeastOnce);
        properties.retain_available = Some(false);
        properties.shared_subscription_available = Some(false);
        properties.subscription_identifiers_available = Some(false);
    }
    ConnAck {
        session_present: false,
        reason: ReasonCode::Success,
        properties,
    }
}
