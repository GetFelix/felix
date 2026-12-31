//! openraft's `RaftLogStorage` over a [`DiskLog`]: append, truncate and the
//! vote.
//!
//! openraft serializes these calls, which is what lets each one read the
//! tail and then act on it.

use std::io;
use std::ops::Deref;
use std::sync::Arc;
use std::time::Duration;

use openraft::OptionalSend;
use openraft::entry::{EntryPayload, RaftEntry};
use openraft::storage::{IOFlushed, LogState, RaftLogStorage};
use openraft::type_config::alias::{CommittedLeaderIdOf, LogIdOf, VoteOf};
use openraft::vote::{RaftLeaderId, RaftVote};

use super::RaftStore;
use super::codec::record_from_entry;
use super::frame_log::{LogStart, epoch_offset};
use super::purged::Purged;
use super::slow::WriteTimes;
use super::{
    EntryCodec, LogPoint, LogReader, LogTypes, RaftLog, VoteTimer, WrittenPoint, generation_of,
    invalid, log_id, term_at, term_of_generation,
};
#[cfg(any(doc, test))]
use crate::DiskLog;
use crate::StorageError;
use crate::disk_log::{WriteClock, WriterAt};
use crate::log::position::one_per_entry;
use crate::log::{
    AppendRecord, Epoch, Index, LogRecord, Offset, RecordMark, UNKNOWN_WRITER, WrittenBy,
};
use crate::raft_copy::VoteMark;
use crate::segment::{RECORD_HEADER_LEN, SEGMENT_HEADER_LEN};

impl<C, K, S: RaftStore> RaftLogStorage<C> for RaftLog<C, K, S>
where
    C: LogTypes,
    CommittedLeaderIdOf<C>: From<u64> + Deref<Target = u64>,
    K: EntryCodec<C>,
{
    type LogReader = LogReader<C, K, S>;

    async fn get_log_state(&mut self) -> io::Result<LogState<C>> {
        let shared = &self.shared;
        let _timed = shared.slow.time(shared.label(), "get_log_state");
        self.log_state().await
    }

    async fn get_log_reader(&mut self) -> Self::LogReader {
        self.reader()
    }

    /// On disk before this returns. See [`DiskLog::save_vote`] for what is
    /// refused. With marks set, the vote mark is synced at the root too,
    /// after the vote: a crash between the two leaves a vote above its mark,
    /// which passes and was never answered.
    async fn save_vote(&mut self, vote: &VoteOf<C>) -> io::Result<()> {
        let _timed = self.shared.slow.time(self.shared.label(), "save_vote");
        let leader_id = vote.leader_id();
        let generation = generation_of(leader_id.term())?;
        let leader = self.shared.codec.encode_node_id(leader_id.node_id());
        let committed = vote.is_committed();
        let mut timing = self.shared.vote_timer.get().map(|timer| Timing {
            ticket: timer.began(),
            timer: Arc::clone(timer),
            began: tokio::time::Instant::now().into_std(),
            done: false,
        });
        self.shared
            .log
            .save_vote(generation, &leader, committed)
            .await
            .map_err(io_error)?;
        if let Some(marking) = self.shared.marking.get() {
            marking
                .marks
                .vote(VoteMark {
                    generation,
                    leader: Some(Arc::from(leader)),
                    committed,
                })
                .await?;
        }
        if let Some(timing) = &mut timing {
            timing.done = true;
            timing.timer.ended(
                timing.ticket,
                // Tokio's clock, so a simulation's paused time governs the
                // election pacing this feeds.
                Some(
                    tokio::time::Instant::now()
                        .into_std()
                        .saturating_duration_since(timing.began),
                ),
            );
        }
        Ok(())
    }

    /// Kept as the log's commit offset with the id's term beside it, written
    /// behind the call and at most once per
    /// [`crate::disk_log::COMMIT_PERSIST_INTERVAL`]: after a crash the id
    /// read back may be older, never newer.
    async fn save_committed(&mut self, committed: Option<LogIdOf<C>>) -> io::Result<()> {
        let _timed = self.shared.slow.time(self.shared.label(), "save_committed");
        match committed {
            None => Ok(()),
            Some(id) => self
                .shared
                .log
                .save_committed(
                    Index::new(id.index()),
                    generation_of(**id.committed_leader_id())?,
                )
                .await
                .map_err(io_error),
        }
    }

    /// The last committed id saved, and only while the log holds that
    /// entry. An open lowers a saved id whose entry a crash took before it
    /// was flushed, and drops one whose index holds another term's entry.
    /// A mismatch found here, on an open log, is an error.
    ///
    /// Only committed entries are purged, so a saved id at or below the
    /// purged id, or none at all, reads back as the purged id.
    async fn read_committed(&mut self) -> io::Result<Option<LogIdOf<C>>> {
        let log = &self.shared.log;
        let (next, saved) = log.committed();
        let index = match next.prev() {
            Some(index) if index >= self.shared.first_index() => index,
            _ => return self.shared.purged_id::<C>(),
        };
        let writer = log.writer_at(index).await.map_err(io_error)?;
        let term = term_at(writer, index)?;
        if generation_of(term)? != saved {
            return Err(invalid(format!(
                "{}: index {index} was saved as committed at {}, but the entry there is of term {term}",
                self.shared.label(),
                match term_of_generation(saved) {
                    Some(term) => format!("term {term}"),
                    None => "no term".to_string(),
                }
            )));
        }
        Ok(Some(log_id::<C>(term, index)))
    }

    /// Returns once the entries are written and a reader sees them.
    /// `callback` fires once a flush has covered them. A flush covers a
    /// prefix of the log, so nothing below them is left out.
    ///
    /// The first entry must be the next index. An empty log takes any first
    /// index and starts there.
    async fn append<I>(&mut self, entries: I, callback: IOFlushed<C>) -> io::Result<()>
    where
        I: IntoIterator<Item = C::Entry> + OptionalSend,
        I::IntoIter: OptionalSend,
    {
        // A panic here would leave openraft waiting on a task whose join
        // handle it drops; as an error it stops the member instead.
        crate::panic_guard::guard("log append", self.append_entries(entries, callback)).await
    }

    /// Cut every entry after `last_log_id`, or every entry with `None`. The
    /// cut is on disk before this returns, newest segment first, so a crash
    /// part way leaves a longer log and never a gap.
    ///
    /// Refused when the log holds another term's entry at that index: the
    /// caller is not describing this log.
    async fn truncate_after(&mut self, last_log_id: Option<LogIdOf<C>>) -> io::Result<()> {
        crate::panic_guard::guard("log truncate_after", self.truncate_entries(last_log_id)).await
    }

    /// Drop every entry up to and including `log_id`. The id is on disk
    /// before anything is deleted, and from then on the log starts after
    /// it. Segments wholly at or below it are deleted, oldest first, each
    /// unlink made durable before the next, so a crash part way leaves a
    /// log with no gap.
    ///
    /// An id past the log's end empties the log, which then starts right
    /// after the id. openraft asks for that at startup when the state
    /// machine is ahead of the log.
    ///
    /// Refused when the log holds another term's entry at that index, and,
    /// under [`RaftLog::purge_within`], past the stored snapshot. Under
    /// [`RaftLog::purge_hides_past`] an id past the stored snapshot is
    /// removed up to the snapshot and hidden from there. An id at or below
    /// the purged id removes nothing new.
    async fn purge(&mut self, log_id: LogIdOf<C>) -> io::Result<()> {
        crate::panic_guard::guard("log purge", self.purge_entries(log_id)).await
    }
}

impl<C, K, S: RaftStore> RaftLog<C, K, S>
where
    C: LogTypes,
    CommittedLeaderIdOf<C>: From<u64> + Deref<Target = u64>,
    K: EntryCodec<C>,
{
    /// Whether the log holds nothing a member could have voted from: no
    /// vote, no record and no purged id. A member that never voted leaves
    /// this, and so does a log directory that was emptied.
    pub async fn is_blank(&self) -> io::Result<bool> {
        let log = &self.shared.log;
        let _ = log.tail_index().await.map_err(io_error)?;
        let (base, tail) = log.index_bounds();
        Ok(matches!(log.accepted_vote(), (0, None, _))
            && self.shared.bounds.lock().on_disk.is_none()
            && tail == base)
    }
}

/// The bodies of the [`RaftLogStorage`] writes, which the trait methods run
/// under [`crate::panic_guard::guard`].
impl<C, K, S: RaftStore> RaftLog<C, K, S>
where
    C: LogTypes,
    CommittedLeaderIdOf<C>: From<u64> + Deref<Target = u64>,
    K: EntryCodec<C>,
{
    async fn append_entries<I>(&mut self, entries: I, callback: IOFlushed<C>) -> io::Result<()>
    where
        I: IntoIterator<Item = C::Entry> + OptionalSend,
        I::IntoIter: OptionalSend,
    {
        crate::hops::mark(crate::hops::Stage::AppendBegin);
        let shared = &self.shared;
        let mut timed = shared.slow.time(shared.label(), "append");
        // A batched log mark that stopped moving would let the log run ahead
        // of it without bound: the append waits while the mark is too far
        // behind, and fails once a mark write failed. Exact marks fail each
        // flush instead.
        if let Some(marking) = shared.marking.get().filter(|marking| !marking.exact) {
            marking.marks.mark_log().caught_up().await?;
        }
        let log = &shared.log;
        let now = now_micros();
        // The log writes a batch into one segment whole, so the entries go
        // down in batches of about a segment each.
        let batch_bytes = shared
            .setup
            .segment_bytes
            .saturating_sub(SEGMENT_HEADER_LEN);
        let record_header = RECORD_HEADER_LEN;
        // Only an append larger than a segment fills `earlier`.
        let mut earlier: Vec<Batch> = Vec::new();
        let entries = entries.into_iter();
        let expected = entries.size_hint().0;
        let mut batch = Batch {
            records: Vec::with_capacity(expected),
            ..Batch::default()
        };
        let mut next = None;
        // The base offset of the next entry in this append, and whether it
        // comes after the offset-rule marker.
        let mut base = None;
        let mut switched = None;
        let mut last = None;
        // Proposers waiting to hear where their entry was written.
        let mut tokens = Vec::new();
        for entry in entries {
            let index = Index::new(entry.index());
            let point = LogPoint {
                term: **entry.log_id().committed_leader_id(),
                index,
            };
            last = Some(point);
            if let EntryPayload::Normal(data) = &entry.payload
                && let Some(token) = shared.codec.written_token(data)
            {
                tokens.push((token, point));
            }
            if next.is_some_and(|next| next != index) {
                return Err(invalid(format!(
                    "{}: an append skips to index {index}",
                    shared.label()
                )));
            }
            next = Some(index.next());
            // A conditional is decided at the offset the entry lands at,
            // derived from the log below it as every member derives it.
            let at = match base {
                Some(base) => base,
                None => shared.append_offset(index)?,
            };
            let rule = match switched {
                Some(rule) => rule,
                None => shared.append_rule(index)?,
            };
            let (record, generation) = record_from_entry::<C, K>(&shared.codec, &entry, at, now)?;
            let end = log.offset_after_record(index, at, &record, rule)?;
            base = Some(end);
            switched = Some(rule || record.mark.is_offset_rule());
            let bytes = record_header
                + record.payload.len() as u64
                + record
                    .headers
                    .as_ref()
                    .map_or(0, |headers| headers.len() as u64);
            if batch.records.is_empty() {
                batch.first = index;
            } else if batch.bytes + bytes > batch_bytes {
                earlier.push(std::mem::replace(&mut batch, Batch::starting_at(index)));
            }
            batch.bytes += bytes;
            // One run per term, as the segment stamps them.
            if batch
                .writers
                .last()
                .is_none_or(|run| run.generation != generation)
            {
                batch.writers.push(Epoch {
                    generation,
                    start_offset: index.get(),
                });
            }
            batch.offsets.push((at, end));
            batch.records.push(record);
        }
        if batch.records.is_empty() {
            callback.io_completed(Ok(()));
            return Ok(());
        }
        let first = earlier.first().map_or(batch.first, |batch| batch.first);
        // openraft is shown no entry until the gap snapshot installs, and
        // the install's purge runs before any later append.
        if shared.bounds.lock().shown_from.is_some() {
            return Err(invalid(format!(
                "{}: an append at index {first} before a snapshot installed over the adopted base",
                shared.label()
            )));
        }

        let tail = match shared.hides() {
            Some(snapshots) => {
                shared.admit(snapshots, first).await?;
                log.tail_index_now()
            }
            None => {
                let (base_index, tail) = log.index_bounds();
                let purged = shared.bounds.lock().on_disk;
                // No entry above the purged id: the log restarts where this
                // append begins. That is right after the purged id when
                // there is one, and anywhere when nothing was ever purged.
                if tail <= shared.first_index() {
                    if purged.is_some_and(|purged| purged.index.next() != first) {
                        return Err(invalid(format!(
                            "{}: an append at index {first} does not follow the purged id",
                            shared.label()
                        )));
                    }
                    if first > tail {
                        // A re-formed voter's base ends at the tail and its
                        // epoch starts at `first`: the offsets between are the
                        // re-form's gap, so the base stays readable below it.
                        // Anything else between could be records the leader
                        // folded into a snapshot, and the log starts afresh.
                        // The epoch's own first append never starts afresh
                        // over records: no snapshot below the first index
                        // carries a stream's base, so that would drop it.
                        match reform_gap(shared.dir(), tail, first).await? {
                            GapCheck::Gap(planned) => {
                                // The entries' conditionals were decided at
                                // the purged id's end. A gap ending anywhere
                                // else would put them at another offset than
                                // a learner installing the gap snapshot.
                                let at = shared.append_offset(first)?;
                                let after = LogStart {
                                    index: tail,
                                    offset: first_offset(log, tail)?,
                                };
                                let derived = epoch_offset(after, first, planned);
                                if at != derived {
                                    return Err(invalid(format!(
                                        "{}: the purged id ends the re-form's gap at offset \
                                         {at}, but the base ends it at {derived}",
                                        shared.label()
                                    )));
                                }
                                log.open_gap(first, at).await.map_err(io_error)?
                            }
                            GapCheck::Other(Some(first_index))
                                if first <= first_index && base_index < tail =>
                            {
                                return Err(invalid(format!(
                                    "{}: the epoch's first append at {first} finds the log \
                                     ending at {tail}, not at its base's end",
                                    shared.label()
                                )));
                            }
                            GapCheck::Other(_) => log
                                .reset_to(
                                    first,
                                    shared.append_offset(first)?,
                                    shared.append_rule(first)?,
                                )
                                .await
                                .map_err(io_error)?,
                        }
                    }
                }
                tail
            }
        };
        // In every fsync mode: a re-form can cut a copy to its saved commit,
        // below an entry it fsynced and counted, and pads only up to the
        // reservations it reads. Before the write: a copy that finds an
        // entry on disk at start counts it as flushed, so a crash between
        // the write and a later raise would leave a counted entry above the
        // synced reservation. A failed raise fails the append and the
        // callback never fires.
        if let (Some(last), Some(end)) = (last, base) {
            shared.reserve_through(last.index, end).await?;
        }
        if earlier
            .iter()
            .chain([&batch])
            .flat_map(|batch| &batch.records)
            .any(|record| matches!(record.mark, RecordMark::Trim { .. }))
        {
            shared.mark_head_trimmed().await?;
        }
        if earlier
            .iter()
            .chain([&batch])
            .flat_map(|batch| &batch.records)
            .any(|record| {
                record.headers.is_some()
                    || matches!(
                        record.mark,
                        RecordMark::Batch(batch)
                            if crate::segment::frame::packed_has_headers(
                                &record.payload,
                                batch.count,
                            )
                    )
            })
        {
            shared.mark_headers_stored().await?;
        }
        if shared.log.seals() {
            shared.mark_encrypted_storage().await?;
        }
        // Read before the write: see `TailCache`.
        let cuts = log.cuts();
        let mut pending = None;
        let write_began = std::time::Instant::now();
        let clock = Arc::new(WriteClock::default());
        let mut backed_off = Duration::ZERO;
        for mut batch in earlier.into_iter().chain([batch]) {
            let (appended, records) = write_until_taken(
                log,
                shared.label(),
                &shared.stopping,
                &mut batch,
                &clock,
                &mut backed_off,
            )
            .await?
            .ok_or_else(|| {
                invalid(format!(
                    "{}: an append at index {} does not continue the log, which ended at {tail}",
                    shared.label(),
                    batch.first
                ))
            })?;
            batch.records = records;
            shared.tail.extend(cuts, batch.into_cached_entries());
            pending = Some(appended);
        }
        if let (Some(last), Some(derived)) = (last, base) {
            let stored = log.next_offset_after(last.index).map_err(io_error)?;
            check_decided(shared.label(), last.index, stored, derived)?;
        }
        timed.write(WriteTimes::of(write_began.elapsed(), &clock, backed_off));
        // Written, not yet on disk: the signal an acknowledgement that does
        // not wait for the fsync goes by.
        shared.positions.send_modify(|at| at.written = last);
        crate::hops::mark(crate::hops::Stage::Written);
        // After the position, so a proposer woken here finds it moved. A
        // write that failed returned above and dropped its tokens unresolved.
        let mut written = Vec::with_capacity(tokens.len());
        for (token, point) in tokens {
            let base_offset = first_offset(log, point.index)?;
            let next_offset = log.next_offset_after(point.index).map_err(io_error)?;
            written.push((
                token,
                WrittenPoint {
                    point,
                    base_offset,
                    next_offset,
                },
            ));
        }
        for (token, point) in written {
            token.resolve(point);
        }

        // A flush covers a prefix of the log, so the last batch's wait
        // stands for the append.
        let pending = pending.expect("at least one batch");

        if shared.written_commit {
            // Raft counts the entries from here; the reservation already
            // covers them.
            callback.io_completed(Ok(()));
            // `flushed` still waits for the log's own fsync.
            let mark = shared
                .marking
                .get()
                .filter(|marking| marking.exact)
                .zip(last)
                .map(|(marking, last)| (marking.marks.clone(), last));
            // With nothing to sync but the log, the sync that covers the
            // append raises `flushed` itself. An exact mark, or a trim's
            // sync, still needs the flush task to do it.
            if mark.is_none()
                && shared.synced.told
                && let Some((target, last)) = log.sync_target(&pending).zip(last)
            {
                shared.raise_when_synced(target, last);
                return Ok(());
            }
            let positions = Arc::clone(shared);
            let raise = move |flushed: io::Result<()>| match flushed {
                Ok(()) => positions.raise_flushed(last),
                // A close flushes everything itself, so a flush it beat to
                // the log lost nothing.
                Err(err) if closed(&err) => {}
                // Raft already counted these entries, so there is no
                // callback to fail. Stop the log rather than leave `flushed`
                // stuck below what it holds.
                Err(err) => positions.log.poison(format!(
                    "a written-commit flush or exact log mark failed ({err})"
                )),
            };
            shared.flushes.push(log, pending, Box::new(raise), mark);
            return Ok(());
        }

        // The exact log mark is synced before Raft hears the entries are on
        // disk, so the callback waits for the flush task.
        let mark = shared
            .marking
            .get()
            .filter(|marking| marking.exact)
            .zip(last)
            .map(|(marking, last)| (marking.marks.clone(), last));
        // Fired here only when no earlier callback is still to come, so
        // callbacks keep the order of their appends.
        let flushed = if shared.flushes.is_empty() && mark.is_none() {
            log.commit_now(&pending)
        } else {
            None
        };
        let done = {
            let shared = Arc::clone(shared);
            move |flushed: io::Result<()>| {
                if flushed.is_ok() {
                    // An append behind this one may have flushed first.
                    shared.raise_flushed(last);
                }
                callback.io_completed(flushed);
            }
        };
        match flushed {
            Some(flushed) => done(flushed.map_err(io_error)),
            None => shared.flushes.push(log, pending, Box::new(done), mark),
        }
        Ok(())
    }

    async fn truncate_entries(&mut self, last_log_id: Option<LogIdOf<C>>) -> io::Result<()> {
        let log = &self.shared.log;
        let _timed = self.shared.slow.time(self.shared.label(), "truncate_after");
        let first = self.shared.first_index();
        let kept = last_log_id.as_ref().map(|id| LogPoint {
            term: **id.committed_leader_id(),
            index: Index::new(id.index()),
        });
        let keep = match last_log_id {
            None => first,
            Some(id) => {
                let index = Index::new(id.index());
                let asked = **id.committed_leader_id();
                let held = if index >= first {
                    match log.writer_at(index).await.map_err(io_error)? {
                        WriterAt::Absent => None,
                        writer => Some(term_at(writer, index)?),
                    }
                } else {
                    // Below the log: only the purged id itself can be named.
                    match self.shared.purged_id::<C>()? {
                        Some(purged) if purged.index() == index.get() => {
                            Some(**purged.committed_leader_id())
                        }
                        _ => {
                            return Err(invalid(format!(
                                "{}: asked to keep through index {index}, below the log's first index {first}",
                                self.shared.label()
                            )));
                        }
                    }
                };
                if held.is_some_and(|term| term != asked) {
                    return Err(invalid(format!(
                        "{}: asked to keep through index {index} of term {asked}, but the entry there is of term {}",
                        self.shared.label(),
                        held.unwrap_or_default()
                    )));
                }
                index.next()
            }
        };
        // After a purge past the log's end the first index is above the
        // tail, and there is nothing to cut. `SegmentSet::truncate` agrees,
        // but only after the fence and a blocking hop.
        if keep >= log.tail_index_now() {
            return Ok(());
        }
        // A flush still waiting on entries this cuts would never reach them
        // and would report the append failed. Each one finishes first.
        // openraft sends one write at a time, so no append lands between the
        // check above and the cut.
        self.shared.drain_flushes().await?;
        // Before the cut, so no read finds here an entry the log has lost.
        self.shared.tail.clear();
        // The mark comes down before the cut, so a crash after it leaves no
        // mark above the log. The batch stays off the shard until the
        // positions have come down too.
        let _held = match self.shared.marking.get() {
            Some(marking) => {
                let held = marking.marks.hold_batched();
                marking.marks.lower_log(kept).await?;
                Some(held)
            }
            None => None,
        };
        log.truncate(keep).await.map_err(io_error)?;
        self.shared.positions.send_modify(|at| at.cut_to(kept));
        Ok(())
    }

    async fn purge_entries(&mut self, log_id: LogIdOf<C>) -> io::Result<()> {
        let shared = &self.shared;
        let log = &shared.log;
        let _timed = shared.slow.time(shared.label(), "purge");
        let index = Index::new(log_id.index());
        // A purge past the end drops entries a flush may still be waiting
        // on, as a truncation does, and so may a hidden purge's admit. One
        // inside the log unlinks only sealed segments below its id, and a
        // flush still due on one of those syncs its open handle, so it does
        // not wait behind the log's fsync (#3263).
        if index.saturating_next() >= log.tail_index_now() || shared.hides().is_some() {
            shared.drain_flushes().await?;
        }
        let term = **log_id.committed_leader_id();
        let next = index.saturating_next();
        let purged = Purged::ending_at(
            index,
            generation_of(term)?,
            shared.end_of(index)?,
            shared.append_rule(next)?,
        );
        if shared
            .bounds
            .lock()
            .shown_from
            .is_some_and(|end| index.saturating_next() < end)
        {
            return Err(invalid(format!(
                "{}: asked to purge through index {index}, inside the adopted base",
                shared.label()
            )));
        }
        if let Some(snapshots) = shared.hides() {
            return shared.purge_hiding(snapshots, purged).await;
        }
        if shared
            .bounds
            .lock()
            .on_disk
            .is_some_and(|on_disk| index <= on_disk.index)
        {
            return Ok(());
        }
        if let Some(covering) = shared.covering.get() {
            let covered = covering.snapshots.covers().map(|last| last.index);
            if covered.is_none_or(|covered| covered < index) {
                return Err(invalid(format!(
                    "{}: asked to purge through index {index}, past the stored snapshot, which covers {covered:?}",
                    shared.label()
                )));
            }
        }
        // An id more than one below the log's base would record a purge with
        // missing entries between it and the first one held.
        let base = log.base_index();
        if index.saturating_next() < base {
            return Err(invalid(format!(
                "{}: asked to purge through index {index}, below the log's base {base}",
                shared.label()
            )));
        }
        shared.check_held(purged).await?;
        // A learner that pulled a re-formed group's base is then sent the
        // snapshot at the gap's end, and openraft purges through it. The
        // base stays below the purged id, as on a re-formed voter: the
        // stream still serves it, and the epoch's first append opens the gap.
        let (base, tail) = log.index_bounds();
        if index.saturating_next() >= tail
            && base < tail
            && matches!(
                reform_gap(shared.dir(), tail, index.saturating_next()).await?,
                GapCheck::Gap(_)
            )
        {
            return shared.store_purged(purged).await;
        }
        shared.remove_through(purged, true).await
    }
}

/// One vote save, told to the [`VoteTimer`]. One that ends early on an
/// error is told as failed.
struct Timing {
    timer: Arc<dyn VoteTimer>,
    ticket: u64,
    began: std::time::Instant,
    done: bool,
}

impl Drop for Timing {
    fn drop(&mut self) {
        if !self.done {
            self.timer.ended(self.ticket, None);
        }
    }
}

/// Entries of one append that go to the log as one batch.
#[derive(Default)]
struct Batch {
    first: Index,
    records: Vec<AppendRecord>,
    offsets: Vec<(Offset, Offset)>,
    writers: Vec<Epoch>,
    bytes: u64,
}

impl Batch {
    fn starting_at(first: Index) -> Self {
        Self {
            first,
            ..Self::default()
        }
    }

    /// The entries as a read of the log returns them, but for the checksum,
    /// which only the segment holds. Each record's `offset` stays its entry's
    /// index for the index-keyed tail cache, paired with its stream offset
    /// span `(base_offset, next_offset)`.
    fn into_cached_entries(self) -> impl Iterator<Item = super::tail_cache::CachedEntry> {
        let Self {
            first,
            records,
            offsets,
            writers,
            ..
        } = self;
        let mut runs = writers.into_iter().peekable();
        let mut generation = UNKNOWN_WRITER;
        records.into_iter().zip(offsets).zip(first.get()..).map(
            move |((record, (base_offset, next_offset)), offset)| {
                while let Some(run) = runs.next_if(|run| run.start_offset <= offset) {
                    generation = run.generation;
                }
                super::tail_cache::CachedEntry {
                    record: LogRecord {
                        offset,
                        timestamp_micros: record.timestamp_micros,
                        checksum: 0,
                        payload: record.payload,
                        mark: record.mark,
                        publisher: record.publisher,
                        headers: record.headers,
                        generation,
                    },
                    base_offset,
                    next_offset,
                }
            },
        )
    }
}

/// What an append past the tail finds against the copy's latest re-form.
enum GapCheck {
    /// `[tail, first)` is the gap the re-form left: the base ends at `tail`
    /// and the epoch starts at `first`, at the first offset the base
    /// records when it records one.
    Gap(Option<Offset>),
    /// Anything else, with the latest base's first index when there is one.
    Other(Option<Index>),
}

/// The base offset of an append's first entry, at `first`. Inside the log
/// it is where the entry before it ends. Past the tail the log starts again
/// at `first`, and a new epoch starts its offsets at its first index.
pub(super) fn first_offset<S: RaftStore>(log: &S, first: Index) -> io::Result<Offset> {
    if first > log.tail_index_now() {
        return Ok(one_per_entry::offset_at(first));
    }
    first.prev().map_or(Ok(0), |below| {
        log.next_offset_after(below).map_err(io_error)
    })
}

async fn reform_gap(dir: &std::path::Path, tail: Index, first: Index) -> io::Result<GapCheck> {
    let dir = dir.to_path_buf();
    let epoch = felix_common::blocking::spawn(move || crate::raft_copy::epoch_file::load(&dir))
        .await
        .map_err(io::Error::other)??;
    Ok(match epoch.and_then(|epoch| epoch.bases.last().copied()) {
        Some(base) if base.base_end() == tail.get() && base.first_index == first.get() => {
            GapCheck::Gap(base.first_offset)
        }
        base => GapCheck::Other(base.map(|base| Index::new(base.first_index))),
    })
}

/// How long an append keeps retrying a write the disk refused before it
/// gives up and the member stops. A full disk usually frees up within that;
/// past it, a stopped member is easier to see than one that hangs.
const REFUSED_WRITE_RETRY: Duration = Duration::from_secs(60);

/// Write `batch`, trying again while the disk refuses it, the log is still
/// sound and the member is not stopping.
///
/// openraft stops a member for good on any append error, and a refused
/// write is not worth that: the log cut the half-written batch off again,
/// so nothing of it is on disk and nothing below it changed. A log the
/// failure poisoned is another matter. Its state on disk is unknown, so its
/// error goes to openraft and the member stops. A refused entry is never
/// reported written while this waits, and the member answers nobody, so it
/// counts toward no majority. Once the disk takes it, it is an entry like
/// any other. A member being stopped gets the disk's error at once, since
/// its stop waits for this append.
///
/// Each try's time on the append thread is added to `clock`, and each
/// backoff to `backed_off`, so a slow append's warning says which it was.
async fn write_until_taken<S: RaftStore>(
    log: &S,
    label: &str,
    stopping: &tokio::sync::watch::Sender<bool>,
    batch: &mut Batch,
    clock: &Arc<WriteClock>,
    backed_off: &mut Duration,
) -> io::Result<Option<(S::Pending, Vec<AppendRecord>)>> {
    let give_up = tokio::time::Instant::now() + REFUSED_WRITE_RETRY;
    let mut backoff = Duration::from_millis(10);
    let mut stop = stopping.subscribe();
    loop {
        let refused = match log
            .append_pending_at_timed(
                batch.first,
                std::mem::take(&mut batch.records),
                WrittenBy::Writers(batch.writers.clone()),
                Some(clock),
            )
            .await
        {
            Ok(written) => return Ok(written),
            Err(refused) => refused,
        };
        let retry = matches!(refused.error, StorageError::Io(_) | StorageError::Full(_))
            && !log.is_poisoned()
            && !*stop.borrow()
            && tokio::time::Instant::now() < give_up;
        match refused.records {
            Some(records) if retry => batch.records = records,
            _ => return Err(io_error(refused.error)),
        }
        tracing::warn!(
            shard = %label,
            index = %batch.first,
            error = %refused.error,
            "a Raft log write was refused; retrying"
        );
        let slept = tokio::time::Instant::now();
        tokio::select! {
            () = tokio::time::sleep(backoff) => {}
            _ = stop.wait_for(|stopping| *stopping) => return Err(io_error(refused.error)),
        }
        *backed_off += slept.elapsed();
        backoff = (backoff * 2).min(Duration::from_secs(1));
    }
}

/// The append through `last` ended at `stored`, and its entries'
/// conditionals were decided up to `derived`. Every member derives these
/// from its own log, so a store and a writer that count an entry's offsets
/// differently would decide conditionals apart: the append fails instead,
/// in release builds too.
fn check_decided(label: &str, last: Index, stored: Offset, derived: Offset) -> io::Result<()> {
    if stored == derived {
        return Ok(());
    }
    Err(invalid(format!(
        "{label}: the append through index {last} ends at offset {stored}, \
         but its entries were decided up to {derived}"
    )))
}

/// A storage error as openraft takes it, keeping an I/O error's kind.
pub(super) fn io_error(err: StorageError) -> io::Error {
    match err {
        StorageError::Io(err) | StorageError::OpenFileLimit(err) => err,
        other => io::Error::other(other),
    }
}

/// The error a flush gets from a log closed under it.
fn closed(err: &io::Error) -> bool {
    err.get_ref()
        .and_then(|err| err.downcast_ref::<StorageError>())
        .is_some_and(|err| matches!(err, StorageError::Closed(_)))
}

/// The timestamp of a blank or membership record. Commands carry their own.
fn now_micros() -> u64 {
    felix_common::clock::system_time()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|since| since.as_micros().min(u128::from(u64::MAX)) as u64)
        .unwrap_or(0)
}

#[cfg(test)]
mod tests;
