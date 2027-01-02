//! Retention on a Raft shard.
//!
//! A Raft log takes no retention bounds: its entries leave only through a
//! purge. Instead the shard's leader reads the stream's bounds on the
//! storage's retention timer and, when they would start the log past the
//! current floor, proposes a head trim to the segment boundary they name.
//! Followers never evaluate the bounds, whose clocks and sizes differ; they
//! apply the floor at the trim's entry like any other. On the same tick every
//! member purges its log below the floor it applied, which frees the disk.
//! See `docs/per-shard-raft.md`, "Retention".

use std::sync::Weak;
use std::time::Duration;

use bytes::Bytes;
use felix_broker::{StreamHandle, TrimFailed};
use felix_replication::raft::AckAt;
use felix_storage::raft_log::FrameStore;

use super::{RaftShards, ShardKey};

/// How long one retention trim may take before the pass gives up on it. The
/// next tick proposes again.
const TRIM_WITHIN: Duration = Duration::from_secs(30);

/// Retention passes on a Raft shard's leader that could not trim: the trim
/// was refused or failed. Logged when the reason changes.
pub(crate) const RETENTION_TRIMS_REFUSED: &str = "felix_broker_raft_retention_trims_refused_total";

/// What one retention pass did.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum Pass {
    /// Not the leader, no bounds, or nothing past the floor to hide.
    Nothing,
    /// A trim moved the floor here.
    Trimmed(u64),
    /// The cut or the trim failed; the next tick tries again.
    Refused(String),
}

/// Test hook: parks a pass after it planned its trim and before it proposes,
/// so a test can change the shard in that window.
#[cfg(test)]
#[derive(Default)]
pub(super) struct Gate {
    armed: std::sync::atomic::AtomicBool,
    pub(super) reached: tokio::sync::Notify,
    pub(super) release: tokio::sync::Notify,
}

#[cfg(test)]
impl Gate {
    pub(super) fn arm(&self) {
        self.armed.store(true, std::sync::atomic::Ordering::SeqCst);
    }

    async fn pause(&self) {
        if self.armed.swap(false, std::sync::atomic::Ordering::SeqCst) {
            self.reached.notify_one();
            self.release.notified().await;
        }
    }
}

/// Reclaim timer used when `retention_check_interval` is zero, keeping
/// retention itself off while still sealing and purging freed space.
pub(super) const RECLAIM_WITHOUT_RETENTION_INTERVAL: Duration = Duration::from_secs(60);

impl RaftShards {
    /// Run [`Self::enforce_retention`] (when `run_retention` is true), seal
    /// trim-covered active segments, and purge below the floor for `key` every
    /// `interval` until the member closes, which aborts the task, or the
    /// shards are dropped.
    pub(super) fn spawn_retention(
        me: Weak<Self>,
        key: ShardKey,
        log: FrameStore,
        stream: StreamHandle,
        interval: Duration,
        run_retention: bool,
    ) -> tokio::task::JoinHandle<()> {
        tokio::spawn(async move {
            let mut ticker = tokio::time::interval(interval);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            // Not on open: a member that just won its term has not moved its
            // stream to the committed tail yet.
            ticker.tick().await;
            // Logged when it changes, not on every tick.
            let mut refused: Option<String> = None;
            let mut purged = None;
            loop {
                ticker.tick().await;
                let Some(shards) = me.upgrade() else { return };
                if run_retention {
                    if let Some(storage) = shards.broker.durable_storage() {
                        let bounds =
                            storage.stream_retention(&key.tenant_id, &key.namespace, &key.stream);
                        log.bound_segment_size(storage.config().segment_size_bytes, bounds.bytes);
                    }
                    match shards.enforce_retention(&key, &log, &stream).await {
                        Pass::Nothing => {}
                        Pass::Trimmed(floor) => {
                            refused = None;
                            tracing::info!(shard = ?key, floor, "retention hid the shard below a new floor");
                        }
                        Pass::Refused(why) => {
                            metrics::counter!(RETENTION_TRIMS_REFUSED).increment(1);
                            if refused.as_ref() != Some(&why) {
                                tracing::warn!(shard = ?key, reason = %why, "retention could not trim a Raft shard");
                            }
                            refused = Some(why);
                        }
                    }
                }
                // Every member seals a trim-covered active segment (>= 1 MiB,
                // past the offset-rule marker) and purges its own log below the
                // floor it applied; a fleet with an older member would refuse
                // the snapshot.
                if shards
                    .fleet
                    .supports(felix_common::fleet::RAFT_STREAM_PURGE)
                {
                    if let Err(err) = log.seal_trimmed_active().await {
                        tracing::debug!(shard = ?key, error = %err, "could not seal a trim-covered Raft active segment");
                    }
                    if let Some(at) = shards.purge_below_floor_and_credit(&key, &log).await
                        && purged.replace(at) != Some(at)
                    {
                        tracing::debug!(shard = ?key, through = at, "purged the Raft log below its floor");
                    }
                }
            }
        })
    }

    /// Reclaim space on a durable cache shard every `interval` until the member
    /// closes or the shards are dropped.
    pub(super) fn spawn_cache_reclaim(
        me: Weak<Self>,
        key: ShardKey,
        interval: Duration,
    ) -> tokio::task::JoinHandle<()> {
        tokio::spawn(async move {
            let mut ticker = tokio::time::interval(interval);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            ticker.tick().await;
            let mut purged = None;
            loop {
                ticker.tick().await;
                let Some(shards) = me.upgrade() else { return };
                if let Some(at) = shards.runtime.reclaim_cache_space(&key).await
                    && purged.replace(at) != Some(at)
                {
                    tracing::debug!(shard = ?key, through = at, "reclaimed a Raft cache shard log");
                }
            }
        })
    }

    /// One retention pass on `key`, whose member's log is `log`: when this
    /// broker leads it and the stream's bounds start the log past its floor,
    /// trim to where they start it.
    ///
    /// The trim is not conditional on the tail, as a client's is: the cut is
    /// a sealed segment boundary, at or below the tail and so at or below
    /// any index the trim's entry can take ([`Broker::propose_trim_below`]).
    /// Conditional, a busy shard's publishes would land first and refuse it
    /// on every pass.
    ///
    /// [`Broker::propose_trim_below`]: felix_broker::Broker::propose_trim_below
    pub(super) async fn enforce_retention(
        &self,
        key: &ShardKey,
        log: &FrameStore,
        stream: &StreamHandle,
    ) -> Pass {
        let Some(term) = self.leading(key) else {
            return Pass::Nothing;
        };
        let Some(storage) = self.broker.durable_storage() else {
            return Pass::Nothing;
        };
        let bounds = storage.stream_retention(&key.tenant_id, &key.namespace, &key.stream);
        log.bound_segment_size(storage.config().segment_size_bytes, bounds.bytes);
        let cut = match log.retention_cut(bounds).await {
            Ok(Some(cut)) => cut,
            Ok(None) => return Pass::Nothing,
            Err(err) => return Pass::Refused(err.to_string()),
        };
        if cut <= log.head_trim().map_or(0, |trim| trim.floor) {
            return Pass::Nothing;
        }
        #[cfg(test)]
        self.retention_gate.pause().await;
        let ack = AckAt::for_fsync(&storage.config().fsync_mode);
        let Some(shard) = self.engine.shard(key) else {
            return match self.leading(key) == Some(term) {
                true => Pass::Refused("this broker holds no member of the shard".to_string()),
                false => Pass::Nothing,
            };
        };
        let trimmed = shard.trim_below(
            &self.broker,
            stream,
            Some(term),
            cut,
            Bytes::new(),
            ack,
            TRIM_WITHIN,
        );
        let outcome = match trimmed.await {
            Ok(proposed) => proposed.complete().await.map_err(|failed| match failed {
                TrimFailed::Engine(err) => err.to_string(),
                TrimFailed::Broker(err) => err.to_string(),
            }),
            Err(err) => Err(err.to_string()),
        };
        match outcome {
            Ok(outcome) => Pass::Trimmed(outcome.oldest),
            // Deposed mid-pass: the next leader runs its own.
            Err(_) if self.leading(key) != Some(term) => Pass::Nothing,
            Err(why) => Pass::Refused(why),
        }
    }

    /// Purge `key`'s Raft log below its applied floor, refresh `StorageGuard`'s
    /// local shard size, and when this broker leads `key`, credit the freed
    /// bytes (times replicas) back to the consumer group allowance.
    async fn purge_below_floor_and_credit(&self, key: &ShardKey, log: &FrameStore) -> Option<u64> {
        let before = log.counted_storage_bytes();
        let at = self.runtime.purge_below_floor(key).await;
        let after = log.counted_storage_bytes();
        let guard = self.broker.storage_guard();
        let qkey = felix_broker::ShardQuotaKey::new(
            &key.tenant_id,
            &key.namespace,
            &key.stream,
            key.kind == felix_replication::ShardKind::Cache,
            key.shard,
        );
        guard.set_shard_counted_bytes(&qkey, after);
        if self.leading(key).is_some() && after < before {
            let replicas = self
                .runtime
                .voters(key)
                .map_or(1u64, |v| (v.len().max(1)) as u64);
            guard.freed_bytes(
                &key.tenant_id,
                &key.namespace,
                (before - after).saturating_mul(replicas),
            );
        }
        at
    }
}
