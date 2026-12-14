//! A memory group that runs a cache shard: the logless cache of a broker
//! without a disk. Each write is stamped, given the next index and applied
//! to a [`CacheState`] in one step under that state's lock, and is answered
//! from its own apply. Nothing reads a cache's entries back (no follower,
//! snapshot, watch or restart), so they are not kept in the group's log:
//! the index and the state are the whole record.
//!
//! The keys are spread over [`STRIPES`] states by a hash of the key, each
//! under its own lock, so writes to different keys rarely wait on each
//! other. A key's reads and writes all go to one state. Versions and expiry
//! follow the same rules as a cache group on a disk
//! (`docs/per-shard-raft.md`, "A cache without a disk").

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use bytes::Bytes;
use tokio_util::sync::CancellationToken;

use super::{MemoryGroup, not_appended};
use crate::engine::CommitError;
use crate::raft::cache::{Answer, Bound, CacheCommand, CacheState, Read, Request, stamp};
use crate::raft::engine::{ANONYMOUS, CacheOp, CacheReply, cache_command, cache_reply};
use crate::raft::propose::{Clock, Unstamped};

/// Expiry deletes written in one step, so a mass expiry does not hold the
/// state's lock for long.
const EXPIRE_AT_ONCE: usize = 1024;

/// How long the expiry task waits before it looks again at a group that
/// refused its write.
const EXPIRE_RETRY: Duration = Duration::from_secs(1);

/// How many states a memory cache spreads its keys over. One lock for the
/// whole cache made concurrent puts queue behind each other's apply.
const STRIPES: usize = 16;

pub(super) struct MemoryCache {
    stripes: Box<[parking_lot::RwLock<Held>]>,
    /// Picks a key's stripe. Fixed for the group's life.
    hasher: ahash::RandomState,
    /// The last index a write took, expiries included. Taken under the
    /// stripe's lock, so each state applies its indexes in order.
    index: AtomicU64,
    clock: Clock,
    /// Added to each write's index to give the version a put writes. Taken
    /// from the wall clock at open, so a version handed out before a
    /// restart, or by a group this one replaced, names no value written
    /// here unless that group averaged more than a write a microsecond.
    base: u64,
    /// When the expiry task next wakes by itself, in the log's
    /// microseconds; `u64::MAX` for never.
    next_wake: AtomicU64,
    /// Shared with the expiry task, which waits on it without holding the
    /// group.
    wake: Arc<tokio::sync::Notify>,
    stop: CancellationToken,
}

/// A group dropped without being closed still ends its expiry task.
impl Drop for MemoryCache {
    fn drop(&mut self) {
        self.stop.cancel();
    }
}

struct Held {
    state: CacheState,
    /// The last sequence a write to this state took. Each write's floor is
    /// its own sequence, so the state keeps one answer in all.
    sequence: u64,
}

impl MemoryCache {
    pub(super) fn new(clock: Clock) -> Self {
        let base = clock();
        let stripes = (0..STRIPES)
            .map(|_| {
                parking_lot::RwLock::new(Held {
                    state: CacheState::default().bounded(Bound::UNBOUNDED),
                    sequence: 0,
                })
            })
            .collect();
        Self {
            stripes,
            hasher: ahash::RandomState::new(),
            index: AtomicU64::new(0),
            clock,
            base,
            next_wake: AtomicU64::new(u64::MAX),
            wake: Arc::new(tokio::sync::Notify::new()),
            stop: CancellationToken::new(),
        }
    }

    pub(super) fn stop(&self) {
        self.stop.cancel();
    }

    /// The state `key` lives in.
    fn stripe(&self, key: &str) -> &parking_lot::RwLock<Held> {
        &self.stripes[self.hasher.hash_one(key) as usize % STRIPES]
    }

    /// Stamp `command` from `now`, give it the next index and apply it,
    /// under the caller's hold of the lock. `now` may be read before the
    /// lock is taken: the stamp is held up to the state's time, so stamps
    /// never go back. Returns what it answered.
    fn commit(&self, held: &mut Held, now: u64, command: Unstamped) -> Option<Answer> {
        let at = stamp(now, held.state.time());
        let command = command.stamped(at);
        if let CacheCommand::Put { expires_at, .. } = &command
            && *expires_at != 0
            && *expires_at < self.next_wake.fetch_min(*expires_at, Ordering::AcqRel)
        {
            self.wake.notify_one();
        }
        let index = self.index.fetch_add(1, Ordering::Relaxed) + 1;
        held.state.apply(self.base + index, at, &command)
    }
}

impl MemoryGroup {
    fn cache(&self) -> Result<&MemoryCache, CommitError> {
        self.cache
            .as_ref()
            .ok_or_else(|| not_appended("the memory group does not run a cache shard"))
    }

    /// Apply a cache or counter write routed at `generation` (zero takes
    /// any) and answer what it did. Admitted and answered under the lease,
    /// as every memory group write is.
    pub(crate) fn cache_write(
        &self,
        generation: u64,
        op: CacheOp,
    ) -> Result<CacheReply, CommitError> {
        let cache = self.cache()?;
        self.admit(generation)?;
        // Read before the lock, which every writer of the cache waits on.
        let now = (cache.clock)();
        let answer = {
            let key = match &op {
                CacheOp::Put { key, .. }
                | CacheOp::Delete { key, .. }
                | CacheOp::Add { key, .. } => key,
            };
            let mut held = cache.stripe(key).write();
            held.sequence += 1;
            let request = Request {
                producer: ANONYMOUS,
                sequence: held.sequence,
                floor: held.sequence,
            };
            let (command, ttl) = cache_command(op, request);
            cache.commit(&mut held, now, Unstamped { command, ttl })
        };
        self.answer()?;
        // Every client write is answered by its own apply.
        Ok(cache_reply(answer.unwrap_or(Answer::Forgotten)))
    }

    /// Remove `key`, if it has an unexpired value, and answer that value.
    /// The read and the delete are one step, so no write lands between.
    pub(crate) fn cache_take(
        &self,
        generation: u64,
        key: &str,
    ) -> Result<Option<Bytes>, CommitError> {
        let cache = self.cache()?;
        self.admit(generation)?;
        let taken = {
            let mut held = cache.stripe(key).write();
            let now = (cache.clock)();
            match held.state.read(key, now) {
                Read::Absent => None,
                Read::Expire { version } => {
                    let expire = CacheCommand::Expire {
                        key: key.to_owned(),
                        version,
                    };
                    cache.commit(
                        &mut held,
                        now,
                        Unstamped {
                            command: expire,
                            ttl: 0,
                        },
                    );
                    None
                }
                Read::Value { value, version } => {
                    held.sequence += 1;
                    let request = Request {
                        producer: ANONYMOUS,
                        sequence: held.sequence,
                        floor: held.sequence,
                    };
                    let delete = CacheOp::Delete {
                        key: key.to_owned(),
                        version: Some(version),
                    };
                    let (command, ttl) = cache_command(delete, request);
                    cache.commit(&mut held, now, Unstamped { command, ttl });
                    Some(value)
                }
            }
        };
        self.answer()?;
        Ok(taken)
    }

    /// `key`'s value and version, never one that has expired by the clock
    /// or the log's time. A value only the clock says expired is deleted
    /// first, as a cache group's leader does.
    pub(crate) fn cache_read(&self, key: &str) -> Result<Option<(Bytes, u64)>, CommitError> {
        let cache = self.cache()?;
        self.admit_read()?;
        let stripe = cache.stripe(key);
        let read = stripe.read().state.read(key, (cache.clock)());
        match read {
            Read::Value { value, version } => Ok(Some((value, version))),
            Read::Absent => Ok(None),
            Read::Expire { version } => {
                let mut held = stripe.write();
                let expire = CacheCommand::Expire {
                    key: key.to_owned(),
                    version,
                };
                cache.commit(
                    &mut held,
                    (cache.clock)(),
                    Unstamped {
                        command: expire,
                        ttl: 0,
                    },
                );
                Ok(None)
            }
        }
    }

    /// A counter's sum, if it was ever added to.
    pub(crate) fn counter_read(&self, key: &str) -> Result<Option<i64>, CommitError> {
        let cache = self.cache()?;
        self.admit_read()?;
        Ok(cache.stripe(key).read().state.sum(key))
    }

    /// A read is served only while the group would take a new reader.
    fn admit_read(&self) -> Result<(), CommitError> {
        self.serves_reads()
            .map(|_| ())
            .map_err(|refused| CommitError::NotAppended {
                what: "read",
                detail: match refused {
                    super::MemoryRefusal::LeaseLapsed => {
                        "this broker's control-plane lease has lapsed"
                    }
                    super::MemoryRefusal::NoGroup | super::MemoryRefusal::Stopped => {
                        "the memory group has stopped"
                    }
                },
            })
    }

    /// When the first value expires, if any does.
    #[cfg(test)]
    pub(crate) fn cache_next_expiry(&self) -> Option<u64> {
        let cache = self.cache.as_ref()?;
        cache
            .stripes
            .iter()
            .filter_map(|stripe| stripe.read().state.next_expiry())
            .min()
    }

    /// Delete what has expired, and say how long until the next value
    /// does. `None` when nothing is waiting to expire.
    fn expire_due(&self) -> Option<Duration> {
        let cache = self.cache.as_ref()?;
        if self.admit(0).is_err() {
            return Some(EXPIRE_RETRY);
        }
        // Cleared first: a put into a stripe already passed lowers it again
        // and wakes the task, so the next pass sees that put.
        cache.next_wake.store(u64::MAX, Ordering::Release);
        let now = (cache.clock)();
        let mut next: Option<u64> = None;
        let mut time = now;
        for stripe in &cache.stripes {
            let mut held = stripe.write();
            for (key, version) in held.state.due(now, EXPIRE_AT_ONCE) {
                let command = CacheCommand::Expire { key, version };
                cache.commit(&mut held, now, Unstamped { command, ttl: 0 });
            }
            if let Some(first) = held.state.next_expiry() {
                next = Some(next.map_or(first, |next| next.min(first)));
            }
            time = time.max(held.state.time());
        }
        cache
            .next_wake
            .fetch_min(next.unwrap_or(u64::MAX), Ordering::AcqRel);
        next.map(|next| Duration::from_micros(next.saturating_sub(time)))
    }

    /// Start the cache's expiry task: it deletes each value when it
    /// expires, so a key nobody reads again does not stay in memory. It
    /// wakes when the next value is due or a put brings that time forward,
    /// and ends when the group stops.
    pub(crate) fn start_expiry(self: &Arc<Self>) {
        let Some(cache) = &self.cache else {
            return;
        };
        let stop = cache.stop.clone();
        let wake = Arc::clone(&cache.wake);
        let group = Arc::downgrade(self);
        tokio::spawn(async move {
            loop {
                // Held only for this pass's work, so a group dropped while
                // the task waits is freed, and its cache's drop ends the task.
                let Some(wait) = group.upgrade().map(|group| group.expire_due()) else {
                    return;
                };
                // A put that brings the next expiry forward after the pass
                // leaves a permit, so this wait does not miss it.
                let wake = wake.notified();
                let due = async {
                    match wait {
                        Some(wait) => tokio::time::sleep(wait).await,
                        None => std::future::pending().await,
                    }
                };
                tokio::select! {
                    biased;
                    () = stop.cancelled() => return,
                    () = wake => {}
                    () = due => {}
                }
            }
        });
    }
}

#[cfg(test)]
mod tests;
