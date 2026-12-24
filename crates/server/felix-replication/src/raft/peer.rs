//! Raft messages over the broker transport: a [`RaftTransport`] that sends
//! through the peer pool, and the handler a peer listener answers them with.

use std::net::SocketAddr;
use std::sync::Arc;

use async_trait::async_trait;
use bytes::Bytes;
use felix_wire::internal::{InternalMessage, PeerCapabilities, RaftCall, RaftLayouts};

use std::time::{Duration, Instant};

use felix_common::random::HashMap;
use parking_lot::Mutex;

use super::network::{RaftReply, RaftRequest, RaftTransport, Refused, send_each};
use super::runtime::GroupRuntime;
use super::wire;
use crate::peer::{PeerError, PeerRequester, RaftHandler};

/// Where each broker's internal listener is.
pub trait PeerAddresses: Send + Sync + 'static {
    /// `None` for a broker this one does not know, which is not sent to.
    fn address(&self, broker: &str) -> Option<SocketAddr>;
}

impl<F> PeerAddresses for F
where
    F: Fn(&str) -> Option<SocketAddr> + Send + Sync + 'static,
{
    fn address(&self, broker: &str) -> Option<SocketAddr> {
        self(broker)
    }
}

/// Sends Raft messages to peer brokers over their internal listeners.
///
/// One per broker, shared by every group. A message goes only to a broker
/// that offered [`PeerCapabilities::RAFT`] in its handshake and reads a
/// layout this build writes; for any other the answer is
/// [`Refused::Unreachable`] with the reason, and nothing is sent.
pub struct PeerTransport<R> {
    requester: R,
    addresses: Arc<dyn PeerAddresses>,
    /// When each broker's layout refusal was last logged, so a peer that is
    /// refused on every heartbeat is logged about once a minute.
    logged: Mutex<HashMap<Arc<str>, Instant>>,
}

/// Sends refused because the peer reads no layout this build writes, by
/// `reason`. A refused heartbeat batch counts once.
pub(crate) const PEER_REFUSALS_TOTAL: &str = "felix_broker_raft_peer_refusals_total";
const LOG_EVERY: Duration = Duration::from_secs(60);

impl<R> PeerTransport<R> {
    /// `requester` is normally the broker's `Arc<PeerPool>`.
    pub fn new(requester: R, addresses: Arc<dyn PeerAddresses>) -> Self {
        Self {
            requester,
            addresses,
            logged: Mutex::new(HashMap::default()),
        }
    }

    /// Where `broker` listens and what it offered, once it is known to take
    /// Raft messages in a layout this build writes. Otherwise why not, and
    /// nothing may be sent.
    async fn reach(&self, broker: &Arc<str>) -> Result<(SocketAddr, PeerCapabilities), String>
    where
        R: PeerRequester,
    {
        let addr = self
            .addresses
            .address(broker)
            .ok_or_else(|| "no address is known".to_owned())?;
        // Checked here as well as in the pool, so a requester that does not
        // check cannot send one either.
        let offer = self
            .requester
            .raft_offer(broker, addr)
            .await
            .map_err(|err| err.to_string())?;
        if !offer.capabilities.contains(PeerCapabilities::RAFT) {
            return Err("it has not offered Raft".into());
        }
        if wire::choose_layout(wire::LAYOUTS, offer.layouts).is_none() {
            let stated = offer
                .layouts
                .map_or("no layouts".to_owned(), |l| format!("layouts {l}"));
            let reason = format!(
                "its handshake states Raft {stated} and this build writes {}",
                wire::LAYOUTS
            );
            metrics::counter!(PEER_REFUSALS_TOTAL, "reason" => "layout").increment(1);
            let now = Instant::now();
            let mut logged = self.logged.lock();
            if logged
                .get(broker)
                .is_none_or(|at| now.duration_since(*at) >= LOG_EVERY)
            {
                logged.insert(Arc::clone(broker), now);
                tracing::warn!(peer = %broker, "Raft messages to this peer are refused: {reason}");
            }
            return Err(reason);
        }
        Ok((addr, offer.capabilities))
    }
}

#[async_trait]
impl<R> RaftTransport for PeerTransport<R>
where
    R: PeerRequester + Send + Sync + 'static,
{
    async fn send(&self, mut request: RaftRequest) -> Result<RaftReply, Refused> {
        let broker = Arc::clone(&request.to().broker);
        let unreachable =
            |detail: String| Refused::Unreachable(format!("broker {broker}: {detail}"));
        let (addr, offered) = self.reach(&broker).await.map_err(unreachable)?;
        // A build that predates base pulls would refuse the kind; never
        // asking keeps its refusals out of its logs.
        if matches!(request.body, super::network::Request::BasePull { .. })
            && !offered.contains(PeerCapabilities::RAFT_BASE_PULL)
        {
            return Err(unreachable("it has not offered base pulls".into()));
        }
        // The asker falls back on the leader, so it is told which refusal
        // this is.
        if matches!(request.body, super::network::Request::ReadPoint)
            && !offered.contains(PeerCapabilities::RAFT_READ_POINT)
        {
            return Err(Refused::Predates(Box::new(super::network::Addressee {
                group: request.group().clone(),
                to: request.to().clone(),
            })));
        }
        wire::fit(&mut request);
        let body = wire::encode_request(&request).map_err(|err| unreachable(err.to_string()))?;
        let control = is_cache(request.group()) && wire::for_control_listener(&body);
        let call = InternalMessage::Raft(RaftCall {
            correlation_id: 0,
            body,
        });
        // A full listener at the peer means the peer is up. A full budget
        // here means nothing was sent, so it says nothing about the peer.
        // Either way, answered as unreachable it would back the leader off.
        let addressee = || {
            Box::new(super::network::Addressee {
                group: request.group().clone(),
                to: request.to().clone(),
            })
        };
        let answered = match control {
            true => self.requester.request_control(&broker, addr, call).await,
            false => self.requester.request(&broker, addr, call).await,
        };
        match answered {
            Ok(InternalMessage::RaftAnswer(answer)) => wire::decode_reply(answer.body)
                .map_err(|err| unreachable(format!("its answer does not read: {err}")))?,
            Ok(InternalMessage::ReplicateError(refusal))
                if refusal.code == felix_wire::internal::ErrorCode::Overload =>
            {
                Err(Refused::Slow(addressee()))
            }
            Err(PeerError::Busy { .. }) => Err(Refused::Shed(addressee())),
            // Overloaded, or a refusal from a build that does not know the
            // kind. Raft sends again later either way.
            Ok(other) => Err(unreachable(format!("it answered {:?}", other.kind()))),
            Err(err) => Err(unreachable(err.to_string())),
        }
    }

    /// One message for all of them to a broker that offered
    /// [`PeerCapabilities::RAFT_BEATS`]; to any other, and for a single
    /// heartbeat, each goes as it always did.
    async fn send_beats(
        &self,
        mut beats: Vec<RaftRequest>,
        wait: Duration,
    ) -> Vec<Result<RaftReply, Refused>> {
        let count = beats.len();
        if count <= 1 {
            let Some(beat) = beats.pop() else {
                return Vec::new();
            };
            return vec![self.send(beat).await];
        }
        let broker = Arc::clone(&beats[0].to().broker);
        let all = |detail: String| -> Vec<Result<RaftReply, Refused>> {
            (0..count)
                .map(|_| Err(Refused::Unreachable(format!("broker {broker}: {detail}"))))
                .collect()
        };
        let (addr, offered) = match self.reach(&broker).await {
            Ok(reached) => reached,
            Err(detail) => return all(detail),
        };
        if !offered.contains(PeerCapabilities::RAFT_BEATS) {
            return send_each(self, beats).await;
        }
        let cache = beats.iter().all(|beat| is_cache(beat.group()));
        let body = match wire::encode_beats(&beats, wait) {
            Ok(body) => body,
            Err(err) => return all(err.to_string()),
        };
        let call = InternalMessage::Raft(RaftCall {
            correlation_id: 0,
            body,
        });
        let answered = match cache {
            true => self.requester.request_control(&broker, addr, call).await,
            false => self.requester.request(&broker, addr, call).await,
        };
        match answered {
            Ok(InternalMessage::RaftAnswer(answer)) => {
                match wire::decode_beats_reply(answer.body, count) {
                    Ok(answers) => answers,
                    Err(err) => all(format!("its answer does not read: {err}")),
                }
            }
            Ok(other) => all(format!("it answered {:?}", other.kind())),
            Err(err) => all(err.to_string()),
        }
    }
}

/// Whether `group` is a cache shard's. Its Raft tasks run on a thread of
/// their own, so its heartbeats, votes and read indexes may take a Raft
/// control connection and skip the broker runtime entirely (#3808). A
/// stream group's tasks run on the broker runtime, where moving its
/// messages off only sends more of them through faster, adding work there.
fn is_cache(group: &super::GroupId) -> bool {
    group.shard.kind == crate::ShardKind::Cache
}

#[async_trait]
impl RaftHandler for GroupRuntime {
    async fn answer(&self, from: Option<Arc<str>>, body: Bytes) -> Bytes {
        if wire::is_beats(&body) {
            return self.answer_beats(from, body).await;
        }
        let reply = match (wire::decode_request(body), from) {
            (Err(err), _) => Err(Refused::Unreachable(format!(
                "the message does not read: {err}"
            ))),
            (Ok(_), None) => Err(Refused::Unreachable(
                "the connection has not said which broker it is".to_owned(),
            )),
            (Ok(request), Some(from)) => self.handle_from(&from, request).await,
        };
        wire::encode_reply(&reply)
    }

    fn order_key(&self, body: &Bytes) -> Option<u64> {
        wire::order_key(body)
    }

    /// An append that carries entries goes to openraft in its turn.
    async fn answer_in_turn(
        &self,
        from: Option<Arc<str>>,
        body: Bytes,
        turn: crate::peer::Turn,
    ) -> Bytes {
        let reply = match (wire::decode_request(body), from) {
            (Err(err), _) => Err(Refused::Unreachable(format!(
                "the message does not read: {err}"
            ))),
            (Ok(_), None) => Err(Refused::Unreachable(
                "the connection has not said which broker it is".to_owned(),
            )),
            (Ok(request), Some(from)) => self.handle_in_turn(&from, request, Some(turn)).await,
        };
        wire::encode_reply(&reply)
    }

    fn layouts(&self) -> RaftLayouts {
        wire::LAYOUTS
    }
}

impl GroupRuntime {
    /// A `BEATS` body: each heartbeat answered as on its own, in order.
    async fn answer_beats(&self, from: Option<Arc<str>>, body: Bytes) -> Bytes {
        let refused = |reason: String| wire::encode_reply(&Err(Refused::Unreachable(reason)));
        let (beats, wait, deadline) = match wire::decode_beats(body) {
            Ok(read) => read,
            Err(err) => return refused(format!("the message does not read: {err}")),
        };
        let Some(from) = from else {
            return refused("the connection has not said which broker it is".to_owned());
        };
        let answers =
            super::beats::answer_each(beats, wait, deadline, |beat| self.handle_from(&from, beat))
                .await;
        wire::encode_beats_reply(&answers)
    }
}

#[cfg(test)]
mod tests;
