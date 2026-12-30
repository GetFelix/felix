//! Writer-lane data model: lane/connection commands, the lane manager, and its routing.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Weak};
use std::time::Instant;

use bytes::Bytes;
use dashmap::DashMap;
use dashmap::mapref::entry::Entry;
use tokio::sync::mpsc;

use crate::observability::timings;
use crate::serving::quic::handlers::subscribe::conn_counts::{
    connection_subscriber_unregister, hash64,
};
use crate::serving::quic::handlers::subscribe::egress::{EgressBudget, EgressBytes};
use crate::serving::quic::handlers::subscribe::writer::{
    ConnectionWriterConfig, run_connection_writer, run_writer_lane,
};
use crate::serving::quic::telemetry::{t_counter, t_histogram};

#[derive(Debug)]
pub(super) struct LaneSubscriber {
    pub(super) event_send: quinn::SendStream,
    // Keep the connection alive as long as this subscriber is registered.
    pub(super) _connection: felix_transport::QuicConnection,
    pub(super) _connection_id: Option<u64>,
    pub(super) _unsubscribe_guard: felix_broker::SubscriptionGuard,
}

/// A framed delivery ready for a QUIC send stream: either a single pre-encoded
/// buffer (such as a shared frame or control message) or zero-copy frame parts
/// whose payloads and record header blocks are referenced directly (#3440).
#[derive(Debug, Clone)]
pub(crate) enum WireFrame {
    Single(Bytes),
    Parts(felix_wire::binary::EncodedEventBatchParts),
}

impl WireFrame {
    pub(crate) fn len(&self) -> usize {
        match self {
            Self::Single(bytes) => bytes.len(),
            Self::Parts(parts) => parts.frame_len(),
        }
    }

    pub(crate) fn chunk_count(&self) -> usize {
        match self {
            Self::Single(_) => 1,
            Self::Parts(parts) => parts.segments().len(),
        }
    }

    pub(crate) fn push_chunks(self, out: &mut Vec<Bytes>) {
        match self {
            Self::Single(bytes) => out.push(bytes),
            Self::Parts(parts) => out.extend(parts.into_segments()),
        }
    }

    #[cfg(test)]
    pub(crate) fn to_bytes(&self) -> Bytes {
        match self {
            Self::Single(bytes) => bytes.clone(),
            Self::Parts(parts) => {
                let mut buf = bytes::BytesMut::with_capacity(parts.frame_len());
                for segment in parts.segments() {
                    buf.extend_from_slice(segment);
                }
                buf.freeze()
            }
        }
    }
}

impl From<Bytes> for WireFrame {
    fn from(bytes: Bytes) -> Self {
        Self::Single(bytes)
    }
}

#[derive(Debug)]
pub(super) enum ConnectionCommand {
    Register {
        subscriber_id: u64,
        connection: felix_transport::QuicConnection,
        connection_id: Option<u64>,
        event_send: quinn::SendStream,
        guard: felix_broker::SubscriptionGuard,
    },
    Delivery {
        subscriber_id: u64,
        frame: WireFrame,
        item_count: usize,
        /// Offset of the frame's first record, for drop accounting.
        base_offset: Option<u64>,
        first_enqueued_at: Instant,
        enqueue_at: Instant,
        /// The bytes behind this frame, held until it is written or dropped.
        held: EgressBytes,
    },
    Unregister {
        subscriber_id: u64,
        /// A frame to write after everything queued and before letting the
        /// stream go: `shard_moved`, for a subscription whose shard moved.
        last: Option<Bytes>,
    },
}

#[derive(Debug)]
pub(crate) enum LaneCommand {
    Register {
        subscriber_id: u64,
        connection_id: Option<u64>,
        connection: felix_transport::QuicConnection,
        event_send: quinn::SendStream,
        guard: felix_broker::SubscriptionGuard,
    },
    Delivery {
        subscriber_id: u64,
        frame: WireFrame,
        item_count: usize,
        /// Offset of the frame's first record, for drop accounting.
        base_offset: Option<u64>,
        first_enqueued_at: Instant,
        enqueue_at: Instant,
        /// The bytes behind this frame, held until it is written or dropped.
        held: EgressBytes,
    },
    Unregister {
        subscriber_id: u64,
        // Carried explicitly rather than looked up in `subscriber_connections`.
        // Teardown enqueues this command and then immediately calls
        // `unregister_subscriber`, which removes that entry -- so by the time the
        // lane worker dequeues, the lookup would already miss and the cleanup
        // would be skipped entirely.
        connection_id: Option<u64>,
        /// The subscription's last frame, if it has one. Carried here rather
        /// than as a delivery so it is never dropped: control commands are
        /// sent with backpressure, deliveries are not.
        last: Option<Bytes>,
    },
}

/// One instance per QUIC connection (see `handle_connection`'s `PublishContext`
/// construction), dropped with it, so lane state and its background tasks are
/// never shared between connections or kept after one closes.
#[derive(Debug)]
pub(crate) struct WriterLaneManager {
    pub(super) lanes: Vec<mpsc::Sender<LaneCommand>>,
    pub(super) lane_queue_capacity: usize,
    pub(super) lane_queue_policy: felix_broker::SubQueuePolicy,
    pub(super) lane_queue_highwater: Vec<AtomicUsize>,
    /// `felix_sub_lane_queue_len` per lane, resolved once: a labelled lookup
    /// on every delivery is a per-subscriber cost of every publish.
    pub(super) lane_queue_len: Vec<metrics::Gauge>,
    pub(super) connection_writers: DashMap<u64, mpsc::Sender<ConnectionCommand>>,
    pub(super) subscriber_connections: DashMap<u64, u64>,
    pub(super) connection_queue_capacity: usize,
    pub(super) max_bytes_per_write: usize,
    pub(super) connection_lanes: DashMap<u64, usize>,
    pub(super) subscriber_pins: DashMap<u64, usize>,
    pub(super) shard: crate::config::SubscriberLaneShard,
    pub(super) single_writer_per_conn: bool,
    pub(super) rr_counter: AtomicUsize,
    /// Bounds the bytes this connection's subscriptions have in the lanes and
    /// the connection writer.
    pub(super) egress: Arc<EgressBudget>,
}

#[derive(Debug, Clone, Copy)]
pub(super) struct LaneRuntimeConfig {
    pub(super) flush_max_items: usize,
}

#[derive(Debug)]
pub(super) struct LaneDelivery {
    pub(super) subscriber_id: u64,
    pub(super) frame: WireFrame,
    pub(super) item_count: usize,
    pub(super) first_enqueued_at: Instant,
    pub(super) enqueue_at: Instant,
    pub(super) held: EgressBytes,
}

impl WriterLaneManager {
    pub(crate) fn new(config: &crate::config::BrokerConfig) -> Arc<Self> {
        let requested_lanes = config.subscriber_writer_lanes.max(1);
        let max_lanes = config.max_subscriber_writer_lanes.max(1);
        let lane_count = requested_lanes.min(max_lanes);
        if requested_lanes > max_lanes {
            tracing::warn!(
                requested_lanes,
                max_lanes,
                "subscriber_writer_lanes exceeds max_subscriber_writer_lanes; clamping"
            );
        }
        let queue_depth = config.subscriber_lane_queue_depth.max(1);
        let lane_cfg = LaneRuntimeConfig {
            flush_max_items: config.subscriber_flush_max_items.max(1),
        };
        let mut lanes = Vec::with_capacity(lane_count);
        let mut lane_receivers = Vec::with_capacity(lane_count);
        for _lane_id in 0..lane_count {
            let (tx, rx) = mpsc::channel(queue_depth);
            lanes.push(tx);
            lane_receivers.push(rx);
        }
        let mut lane_queue_highwater = Vec::with_capacity(lane_count);
        for _ in 0..lane_count {
            lane_queue_highwater.push(AtomicUsize::new(0));
        }
        let lane_queue_len = (0..lane_count)
            .map(|lane| metrics::gauge!("felix_sub_lane_queue_len", "lane" => lane.to_string()))
            .collect();
        let manager = Self {
            lanes,
            lane_queue_capacity: queue_depth,
            lane_queue_policy: config.subscriber_lane_queue_policy,
            lane_queue_highwater,
            lane_queue_len,
            connection_writers: DashMap::new(),
            subscriber_connections: DashMap::new(),
            connection_queue_capacity: queue_depth,
            max_bytes_per_write: config.subscriber_max_bytes_per_write.max(1),
            connection_lanes: DashMap::new(),
            subscriber_pins: DashMap::new(),
            shard: config.subscriber_lane_shard,
            single_writer_per_conn: config.subscriber_single_writer_per_conn,
            rr_counter: AtomicUsize::new(0),
            egress: Arc::new(EgressBudget::new(config.subscriber_egress_max_bytes)),
        };
        let manager = Arc::new(manager);
        let weak_manager = Arc::downgrade(&manager);
        for (lane_id, rx) in lane_receivers.into_iter().enumerate() {
            tokio::spawn(run_writer_lane(
                lane_id,
                rx,
                lane_cfg,
                Weak::clone(&weak_manager),
            ));
        }
        manager
    }

    pub(super) fn lane_for_subscriber(&self, subscriber_id: u64) -> usize {
        let lanes = self.lanes.len().max(1);
        hash64(subscriber_id) as usize % lanes
    }

    pub(super) fn lane_for_connection(&self, connection_id: u64) -> usize {
        let lanes = self.lanes.len().max(1);
        *self
            .connection_lanes
            .entry(connection_id)
            .or_insert_with(|| hash64(connection_id) as usize % lanes)
    }

    pub(crate) fn select_lane(&self, subscriber_id: u64, connection_id: Option<u64>) -> usize {
        if self.single_writer_per_conn
            && let Some(connection_id) = connection_id
        {
            return self.lane_for_connection(connection_id);
        }
        // Design intent:
        // - `Auto` defaults to connection ownership to avoid cross-lane contention on shared QUIC
        //   send state when multiple subscribers share one connection.
        // - `SubscriberIdHash` maximizes distribution independent of connection topology.
        // - `RoundRobinPin` assigns once at subscribe time (not per message) so ordering is stable.
        match self.shard {
            crate::config::SubscriberLaneShard::Auto => self.lane_for_subscriber(subscriber_id),
            crate::config::SubscriberLaneShard::SubscriberIdHash => {
                self.lane_for_subscriber(subscriber_id)
            }
            crate::config::SubscriberLaneShard::ConnectionIdHash => match connection_id {
                Some(connection_id) => self.lane_for_connection(connection_id),
                None => self.lane_for_subscriber(subscriber_id),
            },
            crate::config::SubscriberLaneShard::RoundRobinPin => *self
                .subscriber_pins
                .entry(subscriber_id)
                .or_insert_with(|| {
                    self.rr_counter.fetch_add(1, Ordering::Relaxed) % self.lanes.len().max(1)
                }),
        }
    }

    pub(crate) fn unregister_subscriber(&self, subscriber_id: u64, connection_id: Option<u64>) {
        self.subscriber_pins.remove(&subscriber_id);
        self.subscriber_connections.remove(&subscriber_id);
        if let Some(connection_id) = connection_id {
            self.connection_lanes.remove(&connection_id);
        }
    }

    pub(super) fn ensure_connection_writer(
        &self,
        connection_id: u64,
        connection: Option<&felix_transport::QuicConnection>,
    ) -> mpsc::Sender<ConnectionCommand> {
        // Read-locked on the delivery path; `entry` write-locks the shard.
        if let Some(writer) = self.connection_writers.get(&connection_id) {
            return writer.clone();
        }
        match self.connection_writers.entry(connection_id) {
            Entry::Occupied(entry) => entry.get().clone(),
            Entry::Vacant(entry) => {
                let (tx, rx) = mpsc::channel(self.connection_queue_capacity.max(1));
                entry.insert(tx.clone());
                let writer = run_connection_writer(
                    connection_id,
                    rx,
                    ConnectionWriterConfig {
                        max_bytes_per_write: self.max_bytes_per_write,
                        max_queued_per_subscriber: self.connection_queue_capacity,
                        block: matches!(
                            self.lane_queue_policy,
                            felix_broker::SubQueuePolicy::Block
                        ),
                    },
                );
                // Colocate with the connection's transport drivers (`spawn_pump`)
                // so per-write wakeups stay on-thread. Register always creates
                // the writer; the `None` arm only covers a delivery racing
                // ahead of its registration.
                match connection {
                    Some(connection) => {
                        connection.spawn_pump(writer);
                    }
                    None => {
                        tokio::spawn(writer);
                    }
                }
                tx
            }
        }
    }

    pub(super) async fn enqueue_connection(
        &self,
        connection_id: u64,
        cmd: ConnectionCommand,
    ) -> std::result::Result<(), ()> {
        let connection = match &cmd {
            ConnectionCommand::Register { connection, .. } => Some(connection.clone()),
            _ => None,
        };
        let sender = self.ensure_connection_writer(connection_id, connection.as_ref());
        let wait_start = Instant::now();
        // Waits under every policy. The writer sheds per subscription, and
        // shedding here would drop frames for every subscription on the
        // connection whenever one fanout outnumbers this queue.
        let result = sender.send(cmd).await.map_err(|_| ());
        let wait_ns = wait_start.elapsed().as_nanos() as u64;
        timings::record_sub_queue_wait_ns(wait_ns);
        t_histogram!("felix_broker_sub_queue_wait_ns").record(wait_ns as f64);
        t_histogram!("broker_sub_conn_enqueue_wait_ns", "connection_id" => connection_id.to_string())
            .record(wait_ns as f64);
        result
    }

    pub(super) fn update_lane_queue_highwater(&self, lane_idx: usize) {
        let sender = &self.lanes[lane_idx];
        let queue_len = self.lane_queue_capacity.saturating_sub(sender.capacity());
        loop {
            let current = self.lane_queue_highwater[lane_idx].load(Ordering::Relaxed);
            if queue_len <= current {
                break;
            }
            if self.lane_queue_highwater[lane_idx]
                .compare_exchange(current, queue_len, Ordering::Relaxed, Ordering::Relaxed)
                .is_ok()
            {
                t_counter!(
                    "broker_sub_lane_queue_len_highwater",
                    "lane" => lane_idx.to_string()
                )
                .increment((queue_len - current) as u64);
                break;
            }
        }
    }

    pub(crate) async fn enqueue(
        &self,
        lane_idx: usize,
        cmd: LaneCommand,
    ) -> std::result::Result<(), ()> {
        #[cfg(feature = "telemetry")]
        let lane = lane_idx.to_string();
        let sender = &self.lanes[lane_idx];
        let enqueue_wait_start = Instant::now();
        // Waits under every policy, like `enqueue_connection`: a feeder that
        // waits here leaves its records in its own broker queue, which sheds
        // for that subscription alone.
        let result = sender.send(cmd).await.map_err(|_| ());
        let enqueue_wait_ns = enqueue_wait_start.elapsed().as_nanos() as u64;
        t_histogram!("broker_sub_lane_enqueue_block_ns", "lane" => lane.clone())
            .record(enqueue_wait_ns as f64);
        result?;
        t_counter!("broker_sub_lane_enqueued_total", "lane" => lane.clone()).increment(1);
        self.update_lane_queue_highwater(lane_idx);
        let queue_len = self.lane_queue_capacity.saturating_sub(sender.capacity());
        self.lane_queue_len[lane_idx].set(queue_len as f64);
        Ok(())
    }
}

impl Drop for WriterLaneManager {
    fn drop(&mut self) {
        for entry in &self.subscriber_connections {
            connection_subscriber_unregister(Some(*entry.value()));
        }
    }
}
