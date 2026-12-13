//! A memory group that runs a cache shard: the logless cache of a broker
//! without a disk. Each write is stamped, appended and applied to a
//! [`CacheState`] in one step under the state's lock, so the log's order is
//! the state's order and a write is answered from its own apply. Versions
//! and expiry follow the same rules as a cache group on a disk
//! (`docs/per-shard-raft.md`, "Cache and counters").

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use bytes::Bytes;
use felix_storage::raft_log::memory::MemLog;
use tokio_util::sync::CancellationToken;

use super::{MemoryGroup, not_appended, payload};
use crate::engine::CommitError;
use crate::raft::cache::{Answer, Bound, CacheCommand, CacheState, Read, Request, stamp};
use crate::raft::engine::{ANONYMOUS, CacheOp, CacheReply, cache_command, cache_reply};
use crate::raft::propose::{Clock, Record, Unstamped};
use crate::raft::types::ShardTypes;

/// Expiry deletes written in one step, so a mass expiry does not hold the
/// state's lock for long.
const EXPIRE_AT_ONCE: usize = 1024;

/// How long the expiry task waits before it looks again at a group that
/// refused its write.
const EXPIRE_RETRY: Duration = Duration::from_secs(1);

pub(super) struct MemoryCache {
    held: parking_lot::RwLock<Held>,
    clock: Clock,
    /// Added to each entry's index to give the version a put writes. Taken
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
    /// The last sequence a write took. Each write's floor is its own
    /// sequence, so the state keeps one answer in all.
    sequence: u64,
}

impl MemoryCache {
    pub(super) fn new(clock: Clock) -> Self {
        let base = clock();
        Self {
            held: parking_lot::RwLock::new(Held {
                state: CacheState::default().bounded(Bound::UNBOUNDED),
                sequence: 0,
            }),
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

    /// Stamp `commands`, append them to `log` and apply each, under one hold
    /// of the lock. Returns what each answered.
    fn commit(
        &self,
        log: &MemLog<ShardTypes>,
        held: &mut Held,
        commands: Vec<Unstamped>,
    ) -> Result<Vec<Option<Answer>>, CommitError> {
        let at = stamp((self.clock)(), held.state.time());
        let commands: Vec<CacheCommand> = commands
            .into_iter()
            .map(|command| command.stamped(at))
            .collect();
        let count = commands.len() as u64;
        let payloads = commands.iter().map(|command| {
            payload(Record {
                timestamp_micros: at,
                payload: command.encode(),
                headers: None,
            })
        });
        let last = log
            .append_direct(payloads)
            .map_err(|_| not_appended("the memory group's log is not held for its writes"))?
            .index;
        let first = self.base + last + 1 - count;
        let answers = commands
            .iter()
            .zip(first..)
            .map(|(command, index)| {
                if let CacheCommand::Put { expires_at, .. } = command
                    && *expires_at != 0
                    && *expires_at < self.next_wake.load(Ordering::Acquire)
                {
                    self.next_wake.store(*expires_at, Ordering::Release);
                    self.wake.notify_one();
                }
                held.state.apply(index, at, command)
            })
            .collect();
        Ok(answers)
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
        let answer = {
            let mut held = cache.held.write();
            held.sequence += 1;
            let request = Request {
                producer: ANONYMOUS,
                sequence: held.sequence,
                floor: held.sequence,
            };
            let (command, ttl) = cache_command(op, request);
            cache
                .commit(&self.log, &mut held, vec![Unstamped { command, ttl }])?
                .pop()
                .flatten()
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
            let mut held = cache.held.write();
            match held.state.read(key, (cache.clock)()) {
                Read::Absent => None,
                Read::Expire { version } => {
                    let expire = CacheCommand::Expire {
                        key: key.to_owned(),
                        version,
                    };
                    cache.commit(
                        &self.log,
                        &mut held,
                        vec![Unstamped {
                            command: expire,
                            ttl: 0,
                        }],
                    )?;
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
                    cache.commit(&self.log, &mut held, vec![Unstamped { command, ttl }])?;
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
        let read = cache.held.read().state.read(key, (cache.clock)());
        match read {
            Read::Value { value, version } => Ok(Some((value, version))),
            Read::Absent => Ok(None),
            Read::Expire { version } => {
                let mut held = cache.held.write();
                let expire = CacheCommand::Expire {
                    key: key.to_owned(),
                    version,
                };
                cache.commit(
                    &self.log,
                    &mut held,
                    vec![Unstamped {
                        command: expire,
                        ttl: 0,
                    }],
                )?;
                Ok(None)
            }
        }
    }

    /// A counter's sum, if it was ever added to.
    pub(crate) fn counter_read(&self, key: &str) -> Result<Option<i64>, CommitError> {
        let cache = self.cache()?;
        self.admit_read()?;
        Ok(cache.held.read().state.sum(key))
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
        self.cache.as_ref()?.held.read().state.next_expiry()
    }

    /// Delete what has expired, and say how long until the next value
    /// does. `None` when nothing is waiting to expire.
    fn expire_due(&self) -> Option<Duration> {
        let cache = self.cache.as_ref()?;
        if self.admit(0).is_err() {
            return Some(EXPIRE_RETRY);
        }
        let mut held = cache.held.write();
        let due = held.state.due((cache.clock)(), EXPIRE_AT_ONCE);
        if !due.is_empty() {
            let expires = due
                .into_iter()
                .map(|(key, version)| Unstamped {
                    command: CacheCommand::Expire { key, version },
                    ttl: 0,
                })
                .collect();
            if cache.commit(&self.log, &mut held, expires).is_err() {
                return Some(EXPIRE_RETRY);
            }
        }
        let next = held.state.next_expiry();
        cache
            .next_wake
            .store(next.unwrap_or(u64::MAX), Ordering::Release);
        let now = (cache.clock)().max(held.state.time());
        next.map(|next| Duration::from_micros(next.saturating_sub(now)))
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
