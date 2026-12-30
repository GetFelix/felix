//! openraft's `RaftLogReader` over a [`DiskLog`].

use std::fmt::Debug;
use std::io;
use std::ops::{Bound, Deref, RangeBounds};
use std::sync::Arc;

use openraft::storage::RaftLogReader;
use openraft::type_config::alias::{CommittedLeaderIdOf, VoteOf};
use openraft::vote::{RaftLeaderId, RaftVote};
use openraft::{OptionalSend, RaftTypeConfig};

use super::codec::entry_from_record;
use super::{EntryCodec, LogTypes, RaftStore, Shared, invalid, term_of_generation};
use crate::DiskLog;
use crate::log::Index;

/// Payload bytes one read of the log asks for. A range larger than this is
/// read in pages, and a read that is not of the whole range returns one
/// page, from memory or the segments. Replication sends what that returns
/// as one message, which must stay under the wire's frame limit. Small
/// under test, so the tail cache can hold more than a page.
pub(super) const PAGE_BYTES: usize = if cfg!(test) { 8 << 10 } else { 4 << 20 };

/// Reads entries and the vote. Made by [`super::RaftLog::reader`].
pub struct LogReader<C, K, S: RaftStore = DiskLog> {
    shared: Arc<Shared<K, S>>,
    types: std::marker::PhantomData<fn() -> C>,
}

impl<C, K, S: RaftStore> Clone for LogReader<C, K, S> {
    fn clone(&self) -> Self {
        Self {
            shared: Arc::clone(&self.shared),
            types: std::marker::PhantomData,
        }
    }
}

impl<C, K, S: RaftStore> LogReader<C, K, S>
where
    C: LogTypes,
    CommittedLeaderIdOf<C>: From<u64> + Deref<Target = u64>,
    K: EntryCodec<C>,
{
    pub(super) fn new(shared: Arc<Shared<K, S>>) -> Self {
        Self {
            shared,
            types: std::marker::PhantomData,
        }
    }

    /// The state machine has applied every entry below `next`. Entries from
    /// `next` up stay in memory past the tail cache's capacity, up to a
    /// bound, so apply reads them without a read of the segments. Only
    /// moves up. Until a state machine reports, the cache keeps only its
    /// capacity.
    pub fn applied_below(&self, next: Index) {
        self.shared.tail.applied_below(next);
    }

    /// The first page of entries in `start..end`, below the purged id too.
    /// A re-formed voter's purged id sits at the gap's end with the base
    /// still on disk below it, which it serves to a learner that pulls it.
    pub async fn base_page(&self, start: Index, end: Index) -> io::Result<Vec<C::Entry>> {
        self.entries(start, end, false, true, false).await
    }

    /// Every entry the log holds in `start..end`, or, with `whole` false,
    /// the first page of them. Entries missing at either end of the range
    /// are left out; a gap between two entries is an error. With
    /// `below_purged`, the range may start below the purged id.
    ///
    /// The newest entries come from memory when the range starts among
    /// them, and the rest from the segments. Memory can hold more than a
    /// page of entries still to apply, so a read from it is held to a page
    /// too unless it is `whole`.
    async fn entries(
        &self,
        start: Index,
        end: Index,
        whole: bool,
        below_purged: bool,
        replication: bool,
    ) -> io::Result<Vec<C::Entry>> {
        let log = &self.shared.log;
        'read: loop {
            // A cut between two pages could join records from before it to
            // ones written after it, so the read starts again.
            let cuts = log.cuts();
            let shown = self.shared.first_index();
            let first = if below_purged {
                log.base_index()
            } else {
                shown
            };
            let mut next = start.max(first);
            let mut entries = Vec::new();
            // A closed log refuses a read, and so must this.
            let cached = if log.is_closed() {
                None
            } else {
                let max_bytes = if whole { u64::MAX } else { PAGE_BYTES as u64 };
                self.shared.tail.range(cuts, next, end, max_bytes)
            };
            if let Some(records) = cached {
                #[cfg(test)]
                self.pause().await;
                // A cut since `cuts` was read may have taken some of them,
                // and a purge since `first` was read hides some.
                if log.cuts() != cuts || self.shared.first_index() != shown {
                    continue 'read;
                }
                // The cache keys its records by index.
                for record in records {
                    entries.push(entry_from_record::<C, K>(
                        &self.shared.codec,
                        next,
                        record,
                        first,
                    )?);
                    next = next.next();
                }
                // Memory holds the log's newest entries, so past them
                // there is nothing for the segments to add.
                if !whole || next >= log.tail_index_now() {
                    return Ok(entries);
                }
            }
            while next < end {
                #[cfg(test)]
                self.shared
                    .segment_reads
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                let page = log.read_entries(next, PAGE_BYTES).await;
                // Checked before the error: a head removed under the read
                // fails it as `Trimmed`, and openraft takes a range missing
                // its start, so the read starts again above the new head. A purge
                // whose segments are still on disk moves the first index
                // without a cut.
                if log.cuts() != cuts || self.shared.first_index() != shown {
                    continue 'read;
                }
                let page = match page {
                    Ok(page) => page,
                    Err(crate::StorageError::Corruption(detail))
                        if replication && self.shared.replication_damage.tolerated() =>
                    {
                        // A damaged cold frame must not kill the leader's
                        // openraft core: record it for the replication client
                        // and group watcher, and return what was read so far
                        // (empty when the first page failed).
                        self.shared
                            .replication_damage
                            .record(start, detail.to_string());
                        return Ok(entries);
                    }
                    Err(err) => return Err(io::Error::other(err)),
                };
                if page.is_empty() {
                    break;
                }
                for (index, record) in page {
                    if index >= end {
                        return Ok(entries);
                    }
                    if index != next {
                        return Err(invalid(format!(
                            "{}: the log holds no entry at index {next}, below one at {index}",
                            self.shared.label()
                        )));
                    }
                    entries.push(entry_from_record::<C, K>(
                        &self.shared.codec,
                        index,
                        record,
                        first,
                    )?);
                    next = next.next();
                }
                if !whole {
                    break;
                }
                #[cfg(test)]
                self.pause().await;
            }
            return Ok(entries);
        }
    }
}

#[cfg(test)]
impl<C, K, S: RaftStore> LogReader<C, K, S> {
    /// Stop here if a test asked the next read to: after its first page
    /// from the segments, or after its records from memory.
    async fn pause(&self) {
        let pause = self.shared.pause_after_page.lock().take();
        if let Some((reached, resume)) = pause {
            let _ = reached.send(());
            let _ = resume.await;
        }
    }
}

impl<C, K, S: RaftStore> RaftLogReader<C> for LogReader<C, K, S>
where
    C: LogTypes,
    CommittedLeaderIdOf<C>: From<u64> + Deref<Target = u64>,
    K: EntryCodec<C>,
{
    async fn try_get_log_entries<RB: RangeBounds<u64> + Clone + Debug + OptionalSend>(
        &mut self,
        range: RB,
    ) -> Result<Vec<C::Entry>, io::Error> {
        let (start, end) = bounds(&range);
        self.entries(Index::new(start), Index::new(end), true, false, false)
            .await
    }

    async fn limited_get_log_entries(
        &mut self,
        start: u64,
        end: u64,
    ) -> Result<Vec<C::Entry>, io::Error> {
        self.entries(Index::new(start), Index::new(end), false, false, true)
            .await
    }

    /// The vote as the ballot file holds it: the accepted generation is the
    /// vote's term plus one, and the leader it names is the node voted for.
    async fn read_vote(&mut self) -> Result<Option<VoteOf<C>>, io::Error> {
        let log = &self.shared.log;
        match log.accepted_vote() {
            (0, None, _) => Ok(None),
            // An empty leader is a generation given up, not a vote.
            (generation, Some(leader), committed) if !leader.is_empty() => {
                let Some(term) = term_of_generation(generation) else {
                    return Err(invalid(format!(
                        "{}: a vote for {leader:?} was accepted at no generation",
                        self.shared.label()
                    )));
                };
                let node_id = self.shared.codec.decode_node_id(&leader)?;
                let leader_id = <C as RaftTypeConfig>::LeaderId::new(term, node_id);
                Ok(Some(VoteOf::<C>::from_leader_id(leader_id, committed)))
            }
            (generation, leader, _) => Err(invalid(format!(
                "{}: generation {generation} was accepted from {leader:?}, which is no vote",
                self.shared.label()
            ))),
        }
    }
}

/// `range` as a first index and one past the last.
fn bounds(range: &impl RangeBounds<u64>) -> (u64, u64) {
    let start = match range.start_bound() {
        Bound::Included(start) => *start,
        Bound::Excluded(start) => start.saturating_add(1),
        Bound::Unbounded => 0,
    };
    let end = match range.end_bound() {
        Bound::Included(end) => end.saturating_add(1),
        Bound::Excluded(end) => *end,
        Bound::Unbounded => u64::MAX,
    };
    (start, end)
}
