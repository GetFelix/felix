//! When this instance last logged each shard placement keeps holding.
use felix_common::random::HashMap;
use std::time::{Duration, Instant};

use crate::model::ShardKey;

/// How often a shard that stays held is logged at info.
const HELD_LOG_EVERY: Duration = Duration::from_secs(60);

/// Shards this instance has logged as held, keyed by shard.
#[derive(Default)]
pub(super) struct HeldLog {
    /// When each held shard was last logged ([`Self::held_log_due`]).
    held_logged: HashMap<ShardKey, Instant>,
}

impl HeldLog {
    /// Forget every shard the pass did not read. What keeps the map from
    /// growing as shards are deleted.
    pub(super) fn forget_changed(&mut self, read: &HashMap<ShardKey, u64>) {
        self.held_logged.retain(|key, _| read.contains_key(key));
    }

    /// Whether a wait on `key` that holds it for good until something
    /// changes should be logged now: the first time, then once every
    /// [`HELD_LOG_EVERY`], since placement runs every few seconds.
    pub(super) fn held_log_due(&mut self, key: &ShardKey, now: Instant) -> bool {
        match self.held_logged.get(key) {
            Some(last) if now.saturating_duration_since(*last) < HELD_LOG_EVERY => false,
            _ => {
                self.held_logged.insert(key.clone(), now);
                true
            }
        }
    }
}
