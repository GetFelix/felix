//! PUBLISH: from a packet to a record, a batch, and an acknowledgement.
//!
//! A `PUBACK` is queued only once the write it answers has returned from
//! [`Writes::write`], which is when the stream's consistency level holds, and
//! `PUBACK`s leave in the order the PUBLISHes arrived (MQTT 4.6). Both come
//! from keeping one ordered list of owed answers: a refusal that needs no
//! write waits in it behind earlier publishes instead of overtaking them.
//!
//! The connection has one batch at a time at the broker. Publishes that
//! arrive meanwhile queue, and when the batch returns the leading run of
//! them for one shard goes out as the next one: group commit with no timer.
//! One batch at a time also keeps the producer's sequences in order without
//! any coordination. A broker that numbers each record
//! ([`Writes::sequence_per_record`]) is handed the same batches and pipelines
//! their records itself.

use std::collections::{HashMap, VecDeque};
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use felix_mqtt_wire::{Ack, Packet, Publish, QoS, ReasonCode, Utf8, Version};
use felix_wire::{RESERVED_HEADER_PREFIX, RecordHeaders};
use tokio::io::{AsyncRead, AsyncWrite};

use super::Shared;
use super::connect::Session;
use super::connection::{Connection, End};
use crate::auth::Credential;
use crate::metrics;
use crate::mount::MountedTopic;
use crate::topic::check_topic_name;
use crate::write::{Record, Refusal, Unwritten, WriteAnswer, WriteBatch, WriteError, Writes};

/// Longest the connection stops reading to keep a tenant within its publish
/// quota.
pub(super) const MAX_QUOTA_HOLD: Duration = Duration::from_secs(5);

type ShardKey = (Arc<str>, Arc<str>, u32);
type ReleaseFuture<'a> = Pin<Box<dyn Future<Output = ()> + Send + 'a>>;

/// A connection's publishes between the socket and the broker.
pub(super) struct Publishing<'a> {
    tenant: Arc<str>,
    credential: Option<Credential>,
    producer_id: u64,
    max_inflight: usize,
    reason_strings: bool,
    /// Each shard's next sequence: batches written so far, or records when
    /// the broker numbers each one.
    sequences: HashMap<ShardKey, u64>,
    /// `PUBACK`s owed, in arrival order.
    owed: VecDeque<Owed>,
    /// The position of `owed[0]` among every answer ever owed.
    owed_base: u64,
    queue: VecDeque<Queued>,
    in_flight: Option<InFlight<'a>>,
    /// Post-answer fanout releases whose write already reported its outcome
    /// through the callback and yielded before finishing, driven inline on
    /// the connection task instead of spawning a release task.
    releasing: VecDeque<ReleaseFuture<'a>>,
}

struct Owed {
    packet_id: u16,
    answer: Option<Answer>,
}

struct Answer {
    reason: ReasonCode,
    text: Option<&'static str>,
}

struct Queued {
    target: MountedTopic,
    record: Record,
    /// Position in the owed list; `None` for QoS 0.
    owed: Option<u64>,
}

struct InFlight<'a> {
    answer: tokio::sync::oneshot::Receiver<Result<(), WriteError>>,
    future: ReleaseFuture<'a>,
    key: ShardKey,
    /// The owed position of each record, `None` for QoS 0.
    owed: Vec<Option<u64>>,
    /// The sequences the batch takes once written.
    sequences: u64,
}

impl<'a> Publishing<'a> {
    pub(super) fn new(shared: &Shared, session: &Session) -> Self {
        Self {
            tenant: session.principal.tenant_id().into(),
            credential: session.principal.credential().cloned(),
            producer_id: session.producer_id,
            max_inflight: usize::from(shared.settings.max_inflight),
            reason_strings: session.reason_strings,
            sequences: HashMap::new(),
            owed: VecDeque::new(),
            owed_base: 0,
            queue: VecDeque::new(),
            in_flight: None,
            releasing: VecDeque::new(),
        }
    }

    /// Publishes held for the broker, of any QoS.
    pub(super) fn pending(&self) -> usize {
        self.queue.len() + self.in_flight.as_ref().map_or(0, |batch| batch.owed.len())
    }

    /// Whether the connection has a write at the broker or pending inline
    /// release work.
    pub(super) fn has_work(&self) -> bool {
        self.in_flight.is_some() || !self.releasing.is_empty()
    }

    /// Drive any pending inline release work and the in-flight write, returning
    /// `Some(result)` as soon as the in-flight write reports its outcome through
    /// its callback, or `None` when only a queued inline release finished.
    pub(super) async fn step(&mut self) -> Option<Result<(), WriteError>> {
        if !self.has_work() {
            return std::future::pending().await;
        }
        let mut future_done = false;
        let outcome = std::future::poll_fn(|cx| {
            let mut released_any = false;
            while let Some(release) = self.releasing.front_mut() {
                if release.as_mut().poll(cx).is_ready() {
                    self.releasing.pop_front();
                    released_any = true;
                } else {
                    break;
                }
            }
            if let Some(batch) = self.in_flight.as_mut() {
                if let std::task::Poll::Ready(res) = Pin::new(&mut batch.answer).poll(cx) {
                    return std::task::Poll::Ready(Some(
                        res.unwrap_or(Err(WriteError::OutcomeUnknown("write_dropped"))),
                    ));
                }
                if batch.future.as_mut().poll(cx).is_ready() {
                    future_done = true;
                    return std::task::Poll::Ready(Some(
                        batch
                            .answer
                            .try_recv()
                            .unwrap_or(Err(WriteError::OutcomeUnknown("write_unanswered"))),
                    ));
                }
                if let std::task::Poll::Ready(res) = Pin::new(&mut batch.answer).poll(cx) {
                    return std::task::Poll::Ready(Some(
                        res.unwrap_or(Err(WriteError::OutcomeUnknown("write_dropped"))),
                    ));
                }
            } else if released_any {
                return std::task::Poll::Ready(None);
            }
            std::task::Poll::Pending
        })
        .await;
        if outcome.is_some()
            && !future_done
            && let Some(batch) = self.in_flight.as_mut()
        {
            let pending = std::mem::replace(&mut batch.future, Box::pin(std::future::ready(())));
            self.releasing.push_back(pending);
        }
        outcome
    }

    /// Send the next batch to the broker, if none is out and publishes wait.
    /// Returns how long the connection must stop reading to stay within the
    /// tenant's quota.
    pub(super) fn start(&mut self, writes: &'a Arc<dyn Writes>) -> Option<Duration> {
        if self.in_flight.is_some() {
            return None;
        }
        let first = self.queue.front()?;
        let key = shard_key(&first.target);
        let target = first.target.clone();
        let mut records = Vec::new();
        let mut owed = Vec::new();
        let mut bytes = 0u64;
        while self
            .queue
            .front()
            .is_some_and(|next| shard_key(&next.target) == key)
        {
            let next = self.queue.pop_front().expect("front was just seen");
            bytes += next.record.payload.len() as u64;
            records.push(next.record);
            owed.push(next.owed);
        }
        let records_len = records.len() as u64;
        let hold = writes.admit_produce(&self.tenant, records_len, bytes);
        let batch = WriteBatch {
            tenant_id: Arc::clone(&self.tenant),
            credential: self.credential.clone(),
            target,
            producer_id: self.producer_id,
            sequence: self.sequences.get(&key).copied().unwrap_or(0),
            acknowledged: owed.iter().any(Option::is_some),
            records,
        };
        let sequences = if writes.sequence_per_record() {
            records_len
        } else {
            1
        };
        let (tx, rx) = tokio::sync::oneshot::channel();
        self.in_flight = Some(InFlight {
            answer: rx,
            future: writes.write_then(
                batch,
                WriteAnswer::new(move |res| {
                    let _ = tx.send(res);
                }),
            ),
            key,
            owed,
            sequences,
        });
        Some(hold)
    }

    /// The `PUBACK`s that can go now: every answered one at the front of the
    /// owed list.
    pub(super) fn ready(&mut self) -> Vec<Ack> {
        let mut acks = Vec::new();
        while self.owed.front().is_some_and(|owed| owed.answer.is_some()) {
            let owed = self.owed.pop_front().expect("front was just seen");
            self.owed_base += 1;
            let answer = owed.answer.expect("front was just seen answered");
            let mut ack = Ack::new(owed.packet_id);
            ack.reason = answer.reason;
            if let (true, Some(text)) = (self.reason_strings, answer.text) {
                ack.properties.reason_string = Utf8::try_from(text).ok();
            }
            acks.push(ack);
        }
        acks
    }

    /// Owe an answer to `packet_id`, to be filled in when the write returns.
    fn owe(&mut self, packet_id: u16) -> u64 {
        self.owed.push_back(Owed {
            packet_id,
            answer: None,
        });
        self.owed_base + self.owed.len() as u64 - 1
    }

    fn answer(&mut self, position: u64, reason: ReasonCode, text: Option<&'static str>) {
        let index = (position - self.owed_base) as usize;
        self.owed[index].answer = Some(Answer { reason, text });
    }
}

impl<S: AsyncRead + AsyncWrite + Unpin + Send> Connection<S> {
    /// Queue the `PUBACK`s that are due.
    pub(super) fn release(&mut self, publishing: &mut Publishing<'_>) -> Result<(), End> {
        for ack in publishing.ready() {
            self.queue(&Packet::PubAck(ack))?;
        }
        Ok(())
    }

    /// Take in one PUBLISH: refuse it, or queue it for the broker. Nothing is
    /// answered here except a refusal, and that waits its turn.
    pub(super) fn handle_publish(
        &mut self,
        shared: &Shared,
        session: &Session,
        publishing: &mut Publishing<'_>,
        publish: Publish,
    ) -> Result<(), End> {
        let version = session.version;
        let topic = publish.topic.as_str();
        if check_topic_name(topic).is_err() {
            return Err(End::Disconnect(
                ReasonCode::TopicNameInvalid,
                Some("invalid_topic_name"),
            ));
        }
        // `Maximum QoS` is 1, and retained messages are a later slice. Both
        // are the client's protocol error; 3.1.1 can only be closed.
        if publish.qos == QoS::ExactlyOnce {
            return Err(End::Disconnect(
                ReasonCode::QosNotSupported,
                Some("qos2_unsupported"),
            ));
        }
        if publish.retain {
            return Err(End::Disconnect(
                ReasonCode::RetainNotSupported,
                Some("retain_unsupported"),
            ));
        }
        // No topic alias is offered, so any is out of range.
        if publish.properties.topic_alias.is_some() {
            return Err(End::Disconnect(
                ReasonCode::TopicAliasInvalid,
                Some("topic_alias_invalid"),
            ));
        }
        let packet_id = match (publish.qos, publish.packet_id) {
            (QoS::AtMostOnce, _) => None,
            (_, Some(id)) => Some(id),
            (_, None) => {
                return Err(End::Disconnect(
                    ReasonCode::ProtocolError,
                    Some("protocol_error"),
                ));
            }
        };
        // 3.1.1 was never told the limit, so it is held to by not reading
        // rather than by disconnecting.
        if version == Version::V5
            && packet_id.is_some()
            && publishing.owed.len() >= publishing.max_inflight
        {
            return Err(End::Disconnect(
                ReasonCode::ReceiveMaximumExceeded,
                Some("receive_maximum_exceeded"),
            ));
        }

        let Some(target) = shared.mounts.resolve(session.principal.tenant_id(), topic) else {
            return self.refuse(publishing, version, packet_id, TOPIC_UNMOUNTED);
        };
        if !session
            .principal
            .may_publish(&target.namespace, &target.stream)
        {
            return self.refuse(publishing, version, packet_id, NOT_AUTHORIZED);
        }
        let record = match record(&publish) {
            Ok(record) => record,
            Err(RecordError::ReservedHeader) => {
                return self.refuse(publishing, version, packet_id, RESERVED_HEADER);
            }
            Err(RecordError::Encode) => return Err(End::Close("internal_error")),
        };
        if record.payload.len() + record.headers.len() > shared.writes.max_record_bytes() {
            return self.refuse_too_large(publishing, version, packet_id);
        }
        let owed = packet_id.map(|id| publishing.owe(id));
        publishing.queue.push_back(Queued {
            target,
            record,
            owed,
        });
        Ok(())
    }

    /// A refusal where nothing was written. A 5.0 client with an
    /// acknowledgement to carry it is told per message, in its turn; one
    /// without (QoS 0) is disconnected with the reason, and 3.1.1 has no way
    /// to say no, so that connection ends.
    fn refuse(
        &mut self,
        publishing: &mut Publishing<'_>,
        version: Version,
        packet_id: Option<u16>,
        refusal: Refused,
    ) -> Result<(), End> {
        let (Version::V5, Some(packet_id)) = (version, packet_id) else {
            return Err(End::Disconnect(refusal.reason, Some(refusal.label)));
        };
        metrics::refused(refusal.label);
        let position = publishing.owe(packet_id);
        publishing.answer(position, refusal.reason, Some(refusal.label));
        Ok(())
    }

    /// Refuse a record no shard can take, as [`Self::settle`] answers one the
    /// broker refused: at QoS 0 nobody is owed an answer, so it is dropped.
    fn refuse_too_large(
        &mut self,
        publishing: &mut Publishing<'_>,
        version: Version,
        packet_id: Option<u16>,
    ) -> Result<(), End> {
        let (reason, label) = describe(Refusal::TooLarge);
        if packet_id.is_none() {
            metrics::refused(label);
            return Ok(());
        }
        self.refuse(publishing, version, packet_id, Refused { reason, label })
    }

    /// Take the result of the batch at the broker: answer its `PUBACK`s, or
    /// end the connection when the client must not be answered.
    pub(super) fn settle(
        &mut self,
        publishing: &mut Publishing<'_>,
        version: Version,
        result: Result<(), WriteError>,
    ) -> Result<(), End> {
        let batch = publishing
            .in_flight
            .take()
            .expect("a result comes from a batch in flight");
        let (written, rest) = match result {
            Ok(()) => (batch.owed.len(), None),
            Err(WriteError::Partly { written, rest }) => {
                (written.min(batch.owed.len()), Some(rest))
            }
            Err(WriteError::Refused(refusal)) => (0, Some(Unwritten::Refused(refusal))),
            Err(WriteError::OutcomeUnknown(reason)) => (0, Some(Unwritten::OutcomeUnknown(reason))),
        };
        if written > 0 {
            // A batch is written whole or, when the broker numbers each
            // record, record by record.
            let sequences = if rest.is_none() {
                batch.sequences
            } else {
                written as u64
            };
            *publishing.sequences.entry(batch.key.clone()).or_insert(0) += sequences;
            let done = &batch.owed[..written];
            let acknowledged = done.iter().flatten().count();
            metrics::published("1", acknowledged as u64);
            metrics::published("0", (done.len() - acknowledged) as u64);
            for position in done.iter().flatten() {
                publishing.answer(*position, ReasonCode::Success, None);
            }
        }
        match rest {
            None => {}
            // Not told either way: an error reason would say "not delivered",
            // which may be false. Closing leaves the resend to the client.
            Some(Unwritten::OutcomeUnknown(reason)) => {
                self.release(publishing)?;
                return Err(End::Close(reason));
            }
            Some(Unwritten::Refused(refusal)) => {
                let (reason, label) = describe(refusal);
                let credential = publishing.credential.is_some();
                for position in &batch.owed[written..] {
                    match (version, position) {
                        (Version::V5, Some(position)) => {
                            metrics::refused(label);
                            publishing.answer(*position, reason, Some(label));
                        }
                        (_, Some(_)) => {
                            // The connection ends here, so this logs once per connection.
                            let (namespace, stream, shard) = &batch.key;
                            tracing::warn!(
                                reason = label,
                                credential,
                                namespace = %namespace,
                                stream = %stream,
                                shard,
                                "publish refused, closing the 3.1.1 connection: {}",
                                refusal_hint(refusal, credential),
                            );
                            self.release(publishing)?;
                            return Err(End::Close(label));
                        }
                        // Nobody is owed anything; the message is dropped.
                        (_, None) => metrics::refused(label),
                    }
                }
            }
        }
        self.release(publishing)
    }
}

/// What a client is told when a publish is refused.
struct Refused {
    reason: ReasonCode,
    label: &'static str,
}

const TOPIC_UNMOUNTED: Refused = Refused {
    reason: ReasonCode::TopicNameInvalid,
    label: "unmounted",
};
const NOT_AUTHORIZED: Refused = Refused {
    reason: ReasonCode::NotAuthorized,
    label: "not_authorized",
};
const RESERVED_HEADER: Refused = Refused {
    reason: ReasonCode::ImplementationSpecificError,
    label: "reserved_header",
};

fn describe(refusal: Refusal) -> (ReasonCode, &'static str) {
    match refusal {
        Refusal::NotOwner => (ReasonCode::ImplementationSpecificError, "not_owner"),
        Refusal::HeadersDisabled => (
            ReasonCode::ImplementationSpecificError,
            "record_headers_disabled",
        ),
        // 0x88 is not allowed on a PUBACK.
        Refusal::StreamUnavailable => (ReasonCode::UnspecifiedError, "stream_unavailable"),
        Refusal::NotAuthorized => (NOT_AUTHORIZED.reason, NOT_AUTHORIZED.label),
        // 0x95 is not allowed on a PUBACK.
        Refusal::TooLarge => (ReasonCode::ImplementationSpecificError, "record_too_large"),
        Refusal::StorageQuota => (ReasonCode::QuotaExceeded, "storage_quota"),
        Refusal::DiskLow => (ReasonCode::QuotaExceeded, "disk_low"),
    }
}

/// What an operator can do about a refusal that ends a 3.1.1 connection.
fn refusal_hint(refusal: Refusal, credential: bool) -> &'static str {
    match (refusal, credential) {
        (Refusal::NotOwner, false) => {
            "the connection has no credential to forward, so a shard led by another broker \
             cannot be written; connect with a tenant token or to the shard's leader"
        }
        (Refusal::NotOwner, true) => "this broker does not lead the shard and could not forward",
        (Refusal::StorageQuota, _) => {
            "the tenant or namespace is at its storage quota: trim or delete data, or raise it"
        }
        (Refusal::DiskLow, _) => {
            "the leader's disk is below FELIX_DISK_RESERVE_BYTES: free space on it"
        }
        _ => "the broker refused the write",
    }
}

fn shard_key(target: &MountedTopic) -> ShardKey {
    (
        Arc::clone(&target.namespace),
        Arc::clone(&target.stream),
        target.shard,
    )
}

pub(super) enum RecordError {
    /// A user property named in the `felix.` namespace, which is the
    /// listener's own.
    ReservedHeader,
    Encode,
}

/// The record for a PUBLISH: the topic as the key, the message's fields as
/// `felix.mqtt.*` headers, user properties name for name, and the payload
/// as it came. Names and values are in `docs/mqtt-compatibility.md`.
fn record(publish: &Publish) -> Result<Record, RecordError> {
    build_record(
        publish.topic.as_str(),
        publish.qos,
        &publish.properties,
        &publish.payload,
    )
}

/// Build the Felix record for an MQTT PUBLISH or Will Message: the topic as the
/// key, the message's fields as `felix.mqtt.*` headers, user properties name
/// for name, and the payload untouched.
pub(super) fn build_record(
    topic: &str,
    qos: QoS,
    properties: &felix_mqtt_wire::Properties,
    payload: &Bytes,
) -> Result<Record, RecordError> {
    let text = |value: &str| Bytes::copy_from_slice(value.as_bytes());
    let mut headers: Vec<(String, Bytes)> =
        Vec::with_capacity(6 + properties.user_properties.len());
    let qos = match qos {
        QoS::AtMostOnce => "0",
        _ => "1",
    };
    headers.push(("felix.mqtt.qos".into(), text(qos)));
    if let Some(utf8) = properties.payload_format_indicator {
        headers.push((
            "felix.mqtt.payload_format".into(),
            text(if utf8 { "1" } else { "0" }),
        ));
    }
    if let Some(content_type) = &properties.content_type {
        headers.push((
            "felix.mqtt.content_type".into(),
            text(content_type.as_str()),
        ));
    }
    if let Some(topic) = &properties.response_topic {
        headers.push(("felix.mqtt.response_topic".into(), text(topic.as_str())));
    }
    if let Some(data) = &properties.correlation_data {
        headers.push(("felix.mqtt.correlation_data".into(), data.clone()));
    }
    if let Some(secs) = properties.message_expiry_interval {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |since| since.as_millis() as u64);
        let expires = now.saturating_add(u64::from(secs) * 1000);
        headers.push(("felix.mqtt.expiry".into(), text(&expires.to_string())));
    }
    for (name, value) in &properties.user_properties {
        if name.as_str().starts_with(RESERVED_HEADER_PREFIX) {
            return Err(RecordError::ReservedHeader);
        }
        headers.push((name.as_str().to_owned(), text(value.as_str())));
    }
    let block = RecordHeaders {
        key: Some(text(topic)),
        headers,
    }
    .encode()
    .map_err(|_| RecordError::Encode)?;
    Ok(Record {
        payload: payload.clone(),
        headers: block,
    })
}

/// Publish a clean-session Will Message to its mounted stream on abnormal
/// disconnect or MQTT 5.0 `DISCONNECT` with `DisconnectWithWillMessage`.
pub(super) async fn publish_will(
    shared: &Shared,
    principal: &crate::auth::Principal,
    will: felix_mqtt_wire::Will,
    shutdown: &tokio_util::sync::CancellationToken,
) {
    let topic = will.topic.as_str();
    let Some(target) = shared.mounts.resolve(principal.tenant_id(), topic) else {
        metrics::refused(TOPIC_UNMOUNTED.label);
        tracing::debug!(
            tenant = principal.tenant_id(),
            "mqtt will not published: topic is no longer mounted"
        );
        return;
    };
    if !principal.may_publish(&target.namespace, &target.stream) {
        metrics::refused(NOT_AUTHORIZED.label);
        tracing::debug!(
            tenant = principal.tenant_id(),
            namespace = %target.namespace,
            stream = %target.stream,
            "mqtt will not published: principal is not authorized"
        );
        return;
    }
    let record = match build_record(topic, will.qos, &will.properties, &will.payload) {
        Ok(record) => record,
        Err(RecordError::ReservedHeader) => {
            metrics::refused(RESERVED_HEADER.label);
            return;
        }
        Err(RecordError::Encode) => {
            metrics::refused("internal_error");
            return;
        }
    };
    if record.payload.len() + record.headers.len() > shared.writes.max_record_bytes() {
        metrics::refused(describe(Refusal::TooLarge).1);
        return;
    }
    let qos_label = match will.qos {
        QoS::AtMostOnce => "0",
        _ => "1",
    };
    let acknowledged = will.qos == QoS::AtLeastOnce;
    let payload_len = record.payload.len() as u64;
    let tenant: Arc<str> = principal.tenant_id().into();
    let _ = shared.writes.admit_produce(&tenant, 1, payload_len);
    let batch = WriteBatch {
        tenant_id: tenant,
        credential: principal.credential().cloned(),
        target: target.clone(),
        // Fresh producer id at sequence 0 so an in-flight publish batch from
        // the closing connection can never collide with or shadow the will.
        producer_id: shared.writes.new_producer_id(),
        sequence: 0,
        records: vec![record],
        acknowledged,
    };
    let outcome = tokio::select! {
        biased;
        _ = shutdown.cancelled() => {
            tracing::debug!(
                tenant = principal.tenant_id(),
                namespace = %target.namespace,
                stream = %target.stream,
                "mqtt will publish interrupted by server shutdown"
            );
            return;
        }
        outcome = shared.writes.write(batch) => outcome,
    };
    match outcome {
        Ok(()) => metrics::published(qos_label, 1),
        Err(WriteError::Partly { written, .. }) if written > 0 => {
            metrics::published(qos_label, 1);
        }
        Err(WriteError::Refused(refusal))
        | Err(WriteError::Partly {
            rest: Unwritten::Refused(refusal),
            ..
        }) => {
            let (_, label) = describe(refusal);
            metrics::refused(label);
            tracing::warn!(
                reason = label,
                tenant = principal.tenant_id(),
                namespace = %target.namespace,
                stream = %target.stream,
                shard = target.shard,
                "mqtt will publish refused"
            );
        }
        Err(WriteError::OutcomeUnknown(reason))
        | Err(WriteError::Partly {
            rest: Unwritten::OutcomeUnknown(reason),
            ..
        }) => {
            metrics::refused(reason);
            tracing::warn!(
                reason,
                tenant = principal.tenant_id(),
                namespace = %target.namespace,
                stream = %target.stream,
                shard = target.shard,
                "mqtt will publish outcome unknown"
            );
        }
    }
}
