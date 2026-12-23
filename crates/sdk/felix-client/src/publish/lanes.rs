//! Which stream of the pool carries each shard that has none of its own, when
//! the broker has several listeners.
//!
//! A pooled stream is on one connection, and so on one listener. If a wide
//! stream's shards all shared one, that listener would carry nearly all of
//! the client's traffic. So a stream's shards take turns over a round of
//! pooled streams, one per listener. No more than that: each further stream
//! costs throughput (see `DEFAULT_PUB_SHARD_STREAMS`).
//!
//! Turns go in the order the shards are first published to, because no
//! arithmetic on the shard number would do: a client sends each broker only
//! the shards it owns, and those can be every fourth one.
//!
//! A shard keeps its turn for the client's life. Moving it would put it on
//! two writers while the first still had publishes queued.

use std::net::SocketAddr;
use std::sync::RwLock;

use ahash::RandomState;
use hashbrown::HashMap;

use super::routing::{StreamKey, StreamKeyRef};

/// Shards remembered. Past that a shard's place comes from a hash, which is
/// as steady but spreads less evenly.
const REMEMBERED: usize = 16 * 1024;

pub(crate) struct PoolLanes {
    /// Pool slots, a round of them for each stream to use.
    rounds: Vec<Vec<usize>>,
    /// Seeded per client, so clients do not all start on the same listener.
    hasher: RandomState,
    streams: RwLock<Streams>,
}

#[derive(Default)]
struct Streams {
    slots: HashMap<StreamKey, HashMap<u32, usize, RandomState>, RandomState>,
    shards: usize,
}

impl PoolLanes {
    /// Lanes over a pool whose streams open on demand: slot by slot, each on
    /// the next listener. `None` when there is only one listener to use.
    pub(crate) fn on_demand(pool: usize, listeners: usize) -> Option<Self> {
        let width = listeners.min(pool);
        let slots: Vec<usize> = (0..pool).collect();
        Self::over(slots.chunks_exact(width.max(1)).map(Vec::from).collect())
    }

    /// Lanes over a pool that is already open, given the listener each of its
    /// streams is on.
    pub(crate) fn opened(listeners: &[SocketAddr]) -> Option<Self> {
        let mut by_listener: Vec<(SocketAddr, Vec<usize>)> = Vec::new();
        for (slot, listener) in listeners.iter().enumerate() {
            match by_listener.iter_mut().find(|(addr, _)| addr == listener) {
                Some((_, slots)) => slots.push(slot),
                None => by_listener.push((*listener, vec![slot])),
            }
        }
        let rounds = by_listener.iter().map(|(_, slots)| slots.len()).min()?;
        let round = |round: usize| by_listener.iter().map(|(_, slots)| slots[round]).collect();
        Self::over((0..rounds).map(round).collect())
    }

    fn over(rounds: Vec<Vec<usize>>) -> Option<Self> {
        (rounds.first()?.len() > 1).then(|| Self {
            rounds,
            hasher: RandomState::new(),
            streams: RwLock::default(),
        })
    }

    /// The pool slot of a shard that has been given one.
    pub(super) fn get(&self, stream: StreamKeyRef<'_>, shard: u32) -> Option<usize> {
        let streams = self.streams.read().expect("pool lanes");
        streams.slots.get(&stream)?.get(&shard).copied()
    }

    /// The pool slot of a shard, given now if it has none.
    pub(super) fn assign(&self, stream: StreamKeyRef<'_>, shard: u32) -> usize {
        let hash = self.hasher.hash_one(stream) as usize;
        let width = self.rounds[0].len();
        let round = &self.rounds[hash / width % self.rounds.len()];
        let mut streams = self.streams.write().expect("pool lanes");
        let Streams { slots, shards } = &mut *streams;
        let held = slots.get(&stream);
        if let Some(slot) = held.and_then(|held| held.get(&shard)) {
            return *slot;
        }
        if *shards >= REMEMBERED {
            return round[self.hasher.hash_one((stream, shard)) as usize % width];
        }
        *shards += 1;
        let slot = round[(hash + held.map_or(0, HashMap::len)) % width];
        let key = StreamKey::new(stream.tenant_id, stream.namespace, stream.stream);
        slots.entry(key).or_default().insert(shard, slot);
        slot
    }
}
