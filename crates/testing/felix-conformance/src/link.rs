//! A UDP interposer between a client and one broker, for the connection-fault
//! scenarios.
//!
//! A client is pointed at [`Interposer::addr`] instead of the broker. Each
//! source address the client sends from gets its own upstream socket, the way
//! a NAT would, so every QUIC connection the client opens is a separate flow.
//! [`Interposer::inject`] then breaks those flows in one of three ways (see
//! [`LinkFault`]).
//!
//! A flow the client has not sent on for [`FLOW_IDLE`] is closed and its
//! socket released, so a long suite does not hold one descriptor per
//! connection it ever opened.
//!
//! QUIC runs over UDP and encrypts everything a middlebox could forge, so there
//! is no RST to send: a client learns that a flow is gone from its idle
//! timeout, or from the broker answering on a new one. What differs between
//! the faults is whether the old flow can come back and whether a new one gets
//! through.

use std::collections::HashMap;
use std::collections::HashSet;
use std::collections::hash_map::Entry;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use tokio::net::UdpSocket;
use tokio::sync::{mpsc, watch};
use tokio::time::Instant;

/// Large enough for any UDP datagram, so nothing is truncated on the way.
const MAX_DATAGRAM: usize = 65_536;

/// How long a flow outlives the client's last datagram. Well past the
/// transport's 6-second idle timeout, so the connection on it is already
/// gone: a live one sends keep-alives every 2 seconds.
const FLOW_IDLE: Duration = Duration::from_secs(30);

/// How long a swept flow that was killed by a reset is remembered so a later
/// non-Initial datagram or retransmitted Initial on the same source port does
/// not revive it.
const RESET_MEMORY: Duration = Duration::from_secs(300);

/// Upper bound on remembered swept flows, evicting the soonest to expire.
const MAX_SWEPT_FLOWS: usize = 4096;

/// What a fault step does to the link.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum LinkFault {
    /// Discard every datagram, both ways, for the hold. Flows that outlive it
    /// carry on; new connections through the interposer fail while it holds.
    Drop,
    /// Kill every flow open right now, for good. Their datagrams are discarded
    /// from here on, while a connection opened afterwards goes straight
    /// through: the old connection is gone and a reconnect works at once.
    Reset,
    /// Hold every datagram for the hold, then deliver them in order. Nothing
    /// is lost; everything is late.
    Stall,
}

impl std::fmt::Display for LinkFault {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Drop => "drop",
            Self::Reset => "reset",
            Self::Stall => "stall",
        })
    }
}

/// A UDP interposer in front of one broker's client listener.
///
/// Dropping it stops forwarding.
pub struct Interposer {
    addr: SocketAddr,
    shared: Arc<Shared>,
    stop: watch::Sender<bool>,
}

impl Interposer {
    /// Listen on a fresh loopback port and forward to `upstream`.
    pub async fn start(upstream: SocketAddr) -> Result<Self> {
        Self::start_with_timings(upstream, FLOW_IDLE, RESET_MEMORY).await
    }

    #[cfg(test)]
    async fn start_with_idle(upstream: SocketAddr, idle: Duration) -> Result<Self> {
        Self::start_with_timings(upstream, idle, (idle * 10).max(Duration::from_secs(1))).await
    }

    async fn start_with_timings(
        upstream: SocketAddr,
        idle: Duration,
        reset_memory: Duration,
    ) -> Result<Self> {
        let listener = UdpSocket::bind("127.0.0.1:0")
            .await
            .context("bind the interposer")?;
        let addr = listener
            .local_addr()
            .context("read the interposer address")?;
        let shared = Arc::new(Shared {
            upstream,
            state: Mutex::new(State::default()),
            discards: Mutex::new(HashMap::new()),
        });
        let (stop, stopped) = watch::channel(false);
        tokio::spawn(serve(
            Arc::new(listener),
            Arc::clone(&shared),
            stopped,
            idle,
            reset_memory,
        ));
        Ok(Self { addr, shared, stop })
    }

    /// Where a client should connect to go through the interposer.
    pub fn addr(&self) -> SocketAddr {
        self.addr
    }

    /// Apply `fault`. A drop or a stall lasts `hold` and then heals on its
    /// own; a reset takes effect at once and `hold` is ignored.
    pub fn inject(&self, fault: LinkFault, hold: Duration) {
        let mut state = self.shared.state.lock().expect("interposer lock");
        let until = Instant::now() + hold;
        match fault {
            LinkFault::Drop => state.drop_until = Some(until),
            LinkFault::Stall => state.stall_until = Some(until),
            LinkFault::Reset => state.generation += 1,
        }
    }

    /// End a drop or a stall now. A reset flow stays dead.
    pub fn heal(&self) {
        let mut state = self.shared.state.lock().expect("interposer lock");
        state.drop_until = None;
        state.stall_until = None;
        drop(state);
        self.shared.flush_discards(|_| true);
    }
}

impl Drop for Interposer {
    fn drop(&mut self) {
        self.stop.send_replace(true);
    }
}

struct Shared {
    upstream: SocketAddr,
    state: Mutex<State>,
    /// Discards since the last log line, per (flow, reason). Only the first
    /// of a run is printed, so a long drop does not flood the output.
    discards: Mutex<HashMap<(String, &'static str), u64>>,
}

#[derive(Default)]
struct State {
    drop_until: Option<Instant>,
    stall_until: Option<Instant>,
    /// Bumped by each reset. A flow opened under an older generation is dead.
    generation: u64,
}

impl Shared {
    /// When a datagram on a flow of `generation` may leave, or `None` to
    /// discard it. A discard is logged with the flow and the reason, so a
    /// connect that times out can be traced to the fault that ate it.
    fn verdict(&self, flow: &str, generation: u64) -> Option<Instant> {
        let state = self.state.lock().expect("interposer lock");
        let now = Instant::now();
        let why = if generation != state.generation {
            "flow killed by a reset"
        } else if state.drop_until.is_some_and(|until| now < until) {
            "link dropping"
        } else {
            return Some(state.stall_until.map_or(now, |until| until.max(now)));
        };
        let current = state.generation;
        drop(state);
        let mut discards = self.discards.lock().expect("interposer lock");
        match discards.entry((flow.to_string(), why)) {
            Entry::Occupied(mut seen) => *seen.get_mut() += 1,
            Entry::Vacant(first) => {
                eprintln!(
                    "interposer: discard on {flow}: {why} (flow generation {generation}, current {current})"
                );
                first.insert(0);
            }
        }
        None
    }

    /// Print the suppressed counts for the flows `matching` selects and start
    /// their next run of discards afresh.
    fn flush_discards(&self, matching: impl Fn(&str) -> bool) {
        let mut discards = self.discards.lock().expect("interposer lock");
        discards.retain(|(flow, why), more| {
            if !matching(flow) {
                return true;
            }
            if *more > 0 {
                eprintln!("interposer: discard on {flow}: {why}: dropped {more} more");
            }
            false
        });
    }

    fn generation(&self) -> u64 {
        self.state.lock().expect("interposer lock").generation
    }
}

type Queued = (Instant, Vec<u8>);

struct Flow {
    generation: u64,
    /// Destination connection ID of the Initial that opened the flow, if it
    /// was one. Retransmissions repeat it; a new connection picks a new one.
    initial_dcid: Option<Vec<u8>>,
    /// Source connection IDs the broker has used on this flow. A client's later
    /// Initials are addressed to one of these, so they are not a new connection.
    server_scids: Arc<Mutex<HashSet<Vec<u8>>>>,
    to_upstream: mpsc::UnboundedSender<Queued>,
    /// When the client last sent on the flow, whether or not it was forwarded.
    last_seen: Instant,
    /// Dropping it ends the flow's tasks, which closes its upstream socket.
    _open: watch::Sender<()>,
}

struct SweptFlow {
    generation: u64,
    initial_dcid: Option<Vec<u8>>,
    server_scids: HashSet<Vec<u8>>,
    expires_at: Instant,
}

async fn serve(
    listener: Arc<UdpSocket>,
    shared: Arc<Shared>,
    mut stopped: watch::Receiver<bool>,
    idle: Duration,
    reset_memory: Duration,
) {
    let mut flows: HashMap<SocketAddr, Flow> = HashMap::new();
    let mut swept: HashMap<SocketAddr, SweptFlow> = HashMap::new();
    let mut buf = vec![0u8; MAX_DATAGRAM];
    let mut sweep = tokio::time::interval(idle / 2);
    loop {
        let (len, source) = tokio::select! {
            _ = stopped.changed() => return,
            _ = sweep.tick() => {
                close_idle(&mut flows, &mut swept, &shared, idle, reset_memory);
                continue;
            }
            received = listener.recv_from(&mut buf) => match received {
                Ok(received) => received,
                // A reset from an earlier send, on platforms that report one.
                Err(_) => continue,
            },
        };
        let datagram = &buf[..len];
        // A reset leaves the flow dead for good, but a new connection can reuse
        // the source port. Its Initial, with a connection ID the dead flow never
        // saw, starts a fresh flow; anything else on the dead flow stays dropped.
        if let (Some(old), Some(dcid)) = (flows.get(&source), initial_dcid(datagram))
            && old.generation != shared.generation()
            && old.initial_dcid.as_deref() != Some(dcid)
            && !old.server_scids.lock().expect("scid lock").contains(dcid)
        {
            let label = source.to_string();
            shared.flush_discards(|flow| flow == label || flow == format!("replies to {source}"));
            flows.remove(&source);
        }
        if !flows.contains_key(&source)
            && let Some(old) = swept.get(&source)
        {
            if old.expires_at <= Instant::now() || old.generation == shared.generation() {
                swept.remove(&source);
            } else if initial_dcid(datagram).is_some_and(|dcid| {
                old.initial_dcid.as_deref() != Some(dcid) && !old.server_scids.contains(dcid)
            }) {
                let label = source.to_string();
                shared
                    .flush_discards(|flow| flow == label || flow == format!("replies to {source}"));
                swept.remove(&source);
            } else {
                let _ = shared.verdict(&source.to_string(), old.generation);
                continue;
            }
        }
        let flow = match flows.get_mut(&source) {
            Some(flow) => flow,
            None => match open(source, &listener, &shared).await {
                Ok(mut flow) => {
                    flow.initial_dcid = initial_dcid(datagram).map(<[u8]>::to_vec);
                    flows.entry(source).or_insert(flow)
                }
                // Out of sockets; the client retransmits, and the next
                // datagram tries again.
                Err(_) => continue,
            },
        };
        flow.last_seen = Instant::now();
        if let Some(due) = shared.verdict(&source.to_string(), flow.generation) {
            let _ = flow.to_upstream.send((due, buf[..len].to_vec()));
        }
    }
}

/// Close every flow the client has been silent on for `idle`. Datagrams a
/// fault discards still count, so a flow killed by a reset stays dead for as
/// long as its client keeps trying. Flows killed by a reset are remembered in
/// `swept` for `reset_memory` (bounded by `MAX_SWEPT_FLOWS`).
fn close_idle(
    flows: &mut HashMap<SocketAddr, Flow>,
    swept: &mut HashMap<SocketAddr, SweptFlow>,
    shared: &Shared,
    idle: Duration,
    reset_memory: Duration,
) {
    let now = Instant::now();
    swept.retain(|_, old| now < old.expires_at);
    let current_generation = shared.generation();
    let expired: Vec<SocketAddr> = flows
        .iter()
        .filter(|(_, flow)| now.duration_since(flow.last_seen) >= idle)
        .map(|(source, _)| *source)
        .collect();
    for source in expired {
        let Some(flow) = flows.remove(&source) else {
            continue;
        };
        let label = source.to_string();
        shared.flush_discards(|name| name == label || name == format!("replies to {source}"));
        if flow.generation != current_generation {
            if swept.len() >= MAX_SWEPT_FLOWS
                && !swept.contains_key(&source)
                && let Some(oldest) = swept
                    .iter()
                    .min_by_key(|(_, entry)| entry.expires_at)
                    .map(|(addr, _)| *addr)
            {
                swept.remove(&oldest);
            }
            swept.insert(
                source,
                SweptFlow {
                    generation: flow.generation,
                    initial_dcid: flow.initial_dcid,
                    server_scids: flow.server_scids.lock().expect("scid lock").clone(),
                    expires_at: now + reset_memory,
                },
            );
        }
    }
}

/// The destination connection ID of a QUIC v1 Initial, or `None` for any other
/// datagram.
fn initial_dcid(datagram: &[u8]) -> Option<&[u8]> {
    let [first, version @ .., dcid_len] = datagram.get(..6)? else {
        return None;
    };
    // Long header, fixed bit set, packet type Initial (0b00).
    if first & 0xf0 != 0xc0 || version != [0, 0, 0, 1] {
        return None;
    }
    datagram.get(6..6 + usize::from(*dcid_len))
}

/// The source connection ID of a long-header packet, or `None` for a short
/// header or a truncated one.
fn long_header_scid(datagram: &[u8]) -> Option<&[u8]> {
    if datagram.first()? & 0x80 == 0 {
        return None;
    }
    let dcid_len = usize::from(*datagram.get(5)?);
    let scid_at = 6 + dcid_len;
    let scid_len = usize::from(*datagram.get(scid_at)?);
    datagram.get(scid_at + 1..scid_at + 1 + scid_len)
}

/// Start a flow for `source`: its own upstream socket, a queue each way, and a
/// reader for replies.
async fn open(source: SocketAddr, listener: &Arc<UdpSocket>, shared: &Arc<Shared>) -> Result<Flow> {
    let upstream = Arc::new(
        UdpSocket::bind("127.0.0.1:0")
            .await
            .context("bind an interposer upstream socket")?,
    );
    let generation = shared.generation();
    let server_scids = Arc::new(Mutex::new(HashSet::new()));
    // Closes when the flow is dropped, or the whole interposer with it.
    let (open, stopped) = watch::channel(());

    let (to_upstream, queue) = mpsc::unbounded_channel();
    tokio::spawn(deliver(queue, stopped.clone(), {
        let upstream = Arc::clone(&upstream);
        let to = shared.upstream;
        move |datagram| {
            let upstream = Arc::clone(&upstream);
            async move {
                let _ = upstream.send_to(&datagram, to).await;
            }
        }
    }));

    let (to_source, queue) = mpsc::unbounded_channel();
    tokio::spawn(deliver(queue, stopped.clone(), {
        let listener = Arc::clone(listener);
        move |datagram| {
            let listener = Arc::clone(&listener);
            async move {
                let _ = listener.send_to(&datagram, source).await;
            }
        }
    }));

    tokio::spawn(replies(
        upstream,
        source,
        generation,
        Arc::clone(&server_scids),
        to_source,
        Arc::clone(shared),
        stopped,
    ));
    Ok(Flow {
        generation,
        initial_dcid: None,
        server_scids,
        to_upstream,
        last_seen: Instant::now(),
        _open: open,
    })
}

/// Read what the broker sends back on one flow and queue it for the client.
async fn replies(
    upstream: Arc<UdpSocket>,
    source: SocketAddr,
    generation: u64,
    server_scids: Arc<Mutex<HashSet<Vec<u8>>>>,
    to_source: mpsc::UnboundedSender<Queued>,
    shared: Arc<Shared>,
    mut stopped: watch::Receiver<()>,
) {
    let mut buf = vec![0u8; MAX_DATAGRAM];
    loop {
        let len = tokio::select! {
            _ = stopped.changed() => return,
            received = upstream.recv_from(&mut buf) => match received {
                Ok((len, _)) => len,
                Err(_) => continue,
            },
        };
        if let Some(due) = shared.verdict(&format!("replies to {source}"), generation) {
            if let Some(scid) = long_header_scid(&buf[..len]) {
                server_scids
                    .lock()
                    .expect("scid lock")
                    .insert(scid.to_vec());
            }
            if to_source.send((due, buf[..len].to_vec())).is_err() {
                return;
            }
        }
    }
}

/// Send each queued datagram once its time comes, in order.
async fn deliver<F, Fut>(
    mut queue: mpsc::UnboundedReceiver<Queued>,
    mut stopped: watch::Receiver<()>,
    mut send: F,
) where
    F: FnMut(Vec<u8>) -> Fut,
    Fut: std::future::Future<Output = ()>,
{
    loop {
        let (due, datagram) = tokio::select! {
            _ = stopped.changed() => return,
            next = queue.recv() => match next {
                Some(next) => next,
                None => return,
            },
        };
        tokio::select! {
            biased;
            _ = stopped.changed() => return,
            _ = tokio::time::sleep_until(due) => {}
        }
        send(datagram).await;
    }
}

#[cfg(test)]
mod tests;
