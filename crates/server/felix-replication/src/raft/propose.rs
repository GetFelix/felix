//! Writing a publish through openraft: the queue a shard's batches wait in,
//! the task that hands them to the group, and what a publisher waits on
//! before it is told where its batch landed.
//!
//! The queue is the shard's commit order. A batch is queued when `propose`
//! is called, not when its future is first polled, so a publisher that goes
//! away leaves its batch in place and the one behind keeps its offsets. See
//! `docs/per-shard-raft.md`, "Writing through openraft".

use felix_storage::log::position::one_per_entry;
use felix_storage::log::{Index, Offset};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use bytes::Bytes;
use felix_storage::log::FsyncMode;
use felix_storage::raft_log::{
    FrameStore, LogPoint, LogPositions, RaftLog, WrittenAt, WrittenPoint, WrittenToken,
};
use felix_storage::segment::frame::{FRAME_RECORD_HEADER_LEN, PackedRecords};
use felix_storage::waiters::Waiters;
use futures::Future;
use openraft::error::{ClientWriteError, Fatal, ForwardReason, PreconditionFailed};
use openraft::raft::{ClientWriteResult, WriteOption};
use openraft::type_config::alias::LogIdOf;
use openraft::{Raft, ServerState};
use parking_lot::Mutex;
use tokio::sync::{mpsc, oneshot, watch};
use tokio_util::sync::CancellationToken;

use super::cache::{self, CacheCommand};
use super::codec::ShardCodec;
use super::group::Pace;
use super::lead::Leadership;
use super::machine::{Cache, Machine};
use super::offset_bucket::{self, OffsetBucket};
use super::types::{Command, ProducerMark, ShardTypes};
use super::wire;
use crate::engine::{CommitError, Written};

/// One record of a batch to write.
#[derive(Debug, Clone)]
pub struct Record {
    pub timestamp_micros: u64,
    pub payload: Bytes,
    /// The record's encoded key and headers block.
    pub headers: Option<Bytes>,
}

/// What a publisher's acknowledgement waits for on the leader's own log.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AckAt {
    /// The records are written. A power cut can still take them.
    Written,
    /// The records are fsynced here, or committed, whichever is first.
    Flushed,
}

impl AckAt {
    /// What a stream with fsync policy `mode` waits for: the flush when it
    /// fsyncs on commit, the write otherwise. This only places the
    /// acknowledgement: when the Raft log under it fsyncs is the log's own
    /// mode.
    pub fn for_fsync(mode: &FsyncMode) -> Self {
        match mode {
            FsyncMode::OnCommit => Self::Flushed,
            FsyncMode::Periodic { .. } | FsyncMode::None => Self::Written,
        }
    }
}

/// What wakes a publisher waiting for its batch to be written.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Heard {
    /// The log's write of the batch, as soon as it is on this leader's log.
    Written,
    /// openraft's answer at the apply, for a publisher that waits for the
    /// commit anyway: one wake instead of two. If this member stops
    /// leading or stops before the answer, the publisher is told what the
    /// write says, as with [`Self::Written`].
    Applied,
}

/// When [`super::RaftShard::publish`] answers the publisher. Subscribers
/// get the batch at its commit either way.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AnswerAt {
    /// When the batch is committed. A `Quorum` stream.
    Commit,
    /// Once the batch is on this leader's log as far as its [`AckAt`]
    /// asks, if the leader lease holds then
    /// ([`super::RaftShard::admit_local_ack`]). If it does not, as
    /// [`Self::Majority`] answers under the same [`AckAt`], so never later
    /// than a `Quorum` publish. A `Leader` stream: the batch can still be
    /// lost if this broker stops leading before it commits.
    Lease,
    /// Once a majority of the shard's voters has written the batch
    /// ([`super::RaftShard::await_quorum_ack`]), or at the commit if that
    /// is first. A `Quorum` stream that is not fsynced on commit: the batch
    /// survives a change of leader and process crashes, and is lost only
    /// if a majority of copies each lose their unsynced tail, by a power
    /// cut or a failed flush. With
    /// [`AckAt::Flushed`] it is the commit.
    Majority,
}

/// A publish batch for [`super::RaftShard::propose`]. It must hold a record.
#[derive(Debug, Clone)]
pub struct Batch {
    pub records: Vec<Record>,
    pub ack: AckAt,
    /// The term the caller was admitted at. The batch is written only
    /// while this member leads that term. `None` takes any term.
    pub term: Option<u64>,
    /// Set when the batch is an idempotent producer's.
    pub producer: Option<Sequenced>,
    /// Set on a conditional publish: the offset its first record must be
    /// written at. The batch is sent with a precondition that refuses it,
    /// with nothing appended, anywhere else. A blank stored at the append
    /// is only a backstop behind that.
    /// Never set with `producer`.
    pub expected: Option<u64>,
    /// Set on a head trim: the floor below which reads stop once its one
    /// record, the trim's headers, is committed. With `expected` for a
    /// client's trim; without it for retention's, whose floor is at or
    /// below the tail it was proposed at.
    pub trim: Option<u64>,
    /// Set on an atomic commit: its one record is the encoded commit,
    /// stored with the commit mark. Never with `producer` or `trim`.
    pub commit: bool,
    /// The principal publishing the batch, stored with each record.
    pub publisher: Option<Bytes>,
}

/// An idempotent producer's batch: whose it is and its sequence. The
/// records are stored with both, so every member's log can answer a
/// re-send of the batch. The caller checks the sequence against the
/// leader's log before proposing, and proposes the producer's next batch
/// only once this one is written.
///
/// A batch of several records is one entry, so a log holds all of it or
/// none. Until the fleet finalizes `raft_batch_entries` such a batch is
/// refused with nothing written ([`split`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Sequenced {
    pub producer_id: u64,
    pub sequence: u64,
    /// Set for a producer that numbers records, not batches (Kafka): each
    /// record is a one-record batch of its own, at `sequence` plus its
    /// place here. The records are still one proposal, which is what lets
    /// such a producer's records share a drain instead of taking a round
    /// trip each.
    pub per_record: bool,
}

/// A drain takes no batch that would bring it past this many payload bytes
/// or this many records. openraft appends as much of a drain as it finds
/// waiting in one go, and the group handles nothing else meanwhile. A batch
/// past either on its own is drained alone.
pub(super) const DRAIN_BYTES: usize = 4 * 1024 * 1024;
pub(super) const DRAIN_RECORDS: usize = 4096;

/// The most records one proposal takes: the offset bucket's capacity, so no
/// take leaves the bucket more than its debt allowance short and the burst
/// stays under 2^22 offsets. A batch of more is refused before it is queued.
/// `docs/raft-batch-entries-design.md`, "The restore time line moves to
/// offsets".
pub const MAX_BATCH_RECORDS: usize = offset_bucket::CAPACITY as usize;

const NOT_LEADING: &str = "this broker does not lead the shard";
const OTHER_TERM: &str =
    "this broker does not lead the term the batch was admitted at, so nothing was written";
const IN_PART: &str = "only some of the batch's records were written";
const ELECTING: &str = "this broker is standing for election, so the batch may still be written";
const LEASE_LAPSED: &str = "no majority has answered this leader lately, so nothing was written";
const DISCARDED: &str = "a newer leader discarded the entry";
const STOPPED: &str = "the shard's group stopped";
const UNKNOWN: &str = "the entry was not reported written";
const EMPTY: &str = "the batch held no record";
pub(crate) const NO_INDEX: &str =
    "the write names no log entry, so it is acknowledged only at its commit";
const WRONG_KIND: &str = "the shard's group does not take this kind of write";
const NO_BATCH_ENTRIES: &str = "a conditional or idempotent batch of several records lands whole only once the fleet finalizes raft_batch_entries, so nothing was written";
const NO_TERM: &str = "a conditional write names no term this broker leads, so nothing was written";
const CONDITIONAL_SHAPE: &str = "a conditional publish or a trim cannot carry a producer, and a trim or a commit is one record, so nothing was written";

pub(crate) fn lost(detail: &'static str) -> CommitError {
    CommitError::LeadershipLost {
        what: "write",
        detail,
    }
}

pub(crate) fn stopped() -> CommitError {
    lost(STOPPED)
}

/// A stream's batch sent to a cache shard's group, or a cache write to a
/// stream's. Nothing was written.
pub(crate) fn not_a_stream() -> CommitError {
    lost(WRONG_KIND)
}

/// Why a publisher has no acknowledgement. Like any error from the
/// proposer, the outcome is unknown: records of the batch may commit.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Unacknowledged {
    pub(crate) error: CommitError,
    /// One past the last offset a record of the batch is known to be
    /// written at, if one is. Readers resuming below it go to the log.
    pub(crate) written_end: Option<u64>,
}

impl Unacknowledged {
    /// The error a publisher is told. A refusal openraft made before it
    /// appended any of the batch, with no record of it known written,
    /// becomes [`CommitError::NotAppended`]: a lapsed lease, or a term the
    /// batch was not admitted at. Anything else may have been appended.
    pub(crate) fn told(self) -> CommitError {
        match self.error {
            CommitError::LeadershipLost { what, detail }
                if self.written_end.is_none()
                    && (detail == LEASE_LAPSED || detail == OTHER_TERM || detail == NO_TERM) =>
            {
                CommitError::NotAppended { what, detail }
            }
            error => error,
        }
    }

    /// The batch is known to be written up to `end`, whatever else was said.
    fn reaching(mut self, end: u64) -> Self {
        self.written_end = Some(self.written_end.map_or(end, |known| known.max(end)));
        self
    }
}

impl From<CommitError> for Unacknowledged {
    fn from(error: CommitError) -> Self {
        Self {
            error,
            written_end: None,
        }
    }
}

/// Where a batch's first and last record are.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Span {
    pub(crate) first: WrittenPoint,
    pub(crate) last: WrittenPoint,
}

impl Span {
    /// Where a batch of `records` landed, if this is one run of that many
    /// entries of one term. Anything else is not the batch as proposed.
    pub(super) fn written(self, records: u64) -> Result<Written, CommitError> {
        let Self { first, last } = self;
        let (first, last) = (first.point, last.point);
        if first.term != last.term
            || last.index.get().checked_sub(first.index.get()) != Some(records - 1)
        {
            tracing::error!(?first, ?last, records, "a proposed batch is not one run");
            return Err(lost(UNKNOWN));
        }
        Ok(Written {
            first: self.first.base_offset,
            end: self.last.next_offset,
            generation: last.term,
            index: Some(last.index.get()),
        })
    }

    /// One past the furthest record reported written, whether or not the
    /// span is one run.
    fn end(self) -> u64 {
        self.first.next_offset.max(self.last.next_offset)
    }
}

/// A cache shard's clock, in microseconds. The wall clock outside tests.
pub(crate) type Clock = Arc<dyn Fn() -> u64 + Send + Sync>;

/// A cache write that has no stamp yet. It gets one when the publish task
/// hands it to the group, not when it is queued: see [`Stamper`].
#[derive(Debug, Clone)]
pub(crate) struct Unstamped {
    pub(crate) command: CacheCommand,
    /// How long after its stamp a put expires, in microseconds. Zero is
    /// never.
    pub(crate) ttl: u64,
}

/// The most a cache write's encoding adds to its key and value, and its
/// record header in a batch entry.
const CACHE_WRITE_OVERHEAD: usize = 48 + FRAME_RECORD_HEADER_LEN as usize;

impl Unstamped {
    /// At least what the encoded entry holds of the client's bytes.
    fn bytes(&self) -> usize {
        match &self.command {
            CacheCommand::Put { key, value, .. } => key.len() + value.len(),
            CacheCommand::Delete { key, .. }
            | CacheCommand::Expire { key, .. }
            | CacheCommand::Add { key, .. } => key.len(),
            CacheCommand::Retire { .. } | CacheCommand::Watched => 0,
        }
    }

    /// At most what the write takes in a batch entry.
    fn packed_bytes(&self) -> usize {
        self.bytes() + CACHE_WRITE_OVERHEAD
    }

    fn encode(self, at: u64) -> Bytes {
        self.stamped(at).encode()
    }

    /// The command as stamped `at`: a put with a TTL expires that long after.
    pub(crate) fn stamped(mut self, at: u64) -> CacheCommand {
        if let CacheCommand::Put { expires_at, .. } = &mut self.command
            && self.ttl > 0
        {
            *expires_at = at.saturating_add(self.ttl);
        }
        self.command
    }
}

/// Stamps a cache shard's entries as the publish task writes them.
///
/// A stamp is the leader's clock held up to a floor, so stamps never go
/// back along the log. The floor is the log's time as this member has
/// applied it, or the last stamp issued here if that is later. A term opens
/// only once one of its entries is applied, so by then every entry the
/// leader inherited is applied too, its uncommitted tail included, and
/// what it wrote since was stamped here.
///
/// The write then names the term the floor was read in, and openraft
/// appends it only if this member still leads that term. A member deposed
/// and elected again while a write waited would otherwise append a stamp
/// from below the tail of the leader in between.
pub(crate) struct Stamper {
    #[cfg(test)]
    pub(crate) gate: Arc<Gate>,
    pub(crate) cache: Cache,
    pub(crate) leadership: Arc<Leadership>,
    pub(crate) clock: Clock,
    /// The last stamp issued. It never goes back, whatever term it was for.
    pub(crate) last: u64,
}

/// Where a test holds a stamped write back before openraft is handed it.
#[cfg(test)]
#[derive(Default)]
pub(crate) struct Gate {
    pub(crate) shut: tokio::sync::Mutex<()>,
    /// Drains stamped so far.
    pub(crate) stamped: AtomicU64,
    /// Answer every group write as not known to be written.
    pub(crate) unknown_groups: std::sync::atomic::AtomicBool,
    /// Times the shard's publish task has been polled: one per wake.
    pub(crate) polls: AtomicU64,
}

/// The publish task, counting its polls into [`Gate::polls`].
#[cfg(test)]
pub(crate) struct Polled<F> {
    pub(crate) run: std::pin::Pin<Box<F>>,
    pub(crate) gate: Arc<Gate>,
}

#[cfg(test)]
impl<F: Future> Future for Polled<F> {
    type Output = F::Output;

    fn poll(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<F::Output> {
        self.gate.polls.fetch_add(1, Ordering::Relaxed);
        self.run.as_mut().poll(cx)
    }
}

/// A write this member cannot say whether it appended.
#[cfg(test)]
pub(crate) fn unknown() -> CommitError {
    lost(UNKNOWN)
}

impl Stamper {
    /// Stamp `commands` for the term this member has open and return that
    /// term. `None` if it has none open: nothing may be written.
    pub(super) fn stamp(
        &mut self,
        commands: &mut [Command],
        unstamped: Vec<Unstamped>,
    ) -> Option<u64> {
        let term = self.leadership.lead().served()?;
        let mut at = self.last.max(self.cache.read().time());
        for (command, unstamped) in commands.iter_mut().zip(unstamped) {
            at = cache::stamp((self.clock)(), at);
            command.timestamp_micros = at;
            command.payload = unstamped.encode(at);
        }
        self.last = at;
        Some(term)
    }
}

/// What a batch's entries hold that the data root keeps a marker for. Noted
/// as the batch is split, so the proposer reads no command for it.
#[derive(Debug, Clone, Copy, Default)]
pub(super) struct Holds {
    trim: bool,
    headers: bool,
}

/// A batch on its way to the group.
pub(crate) struct Proposal {
    commands: Vec<Command>,
    holds: Holds,
    /// A cache shard's batch: what each command is once it is stamped.
    /// Empty for a stream's.
    unstamped: Vec<Unstamped>,
    /// [`Batch::term`].
    term: Option<u64>,
    bytes: usize,
    /// The records the commands hold: a batch entry holds several.
    records: usize,
    /// A cache shard's writes that go in one entry with the rest of their
    /// drain ([`split_cache`]).
    one_entry: bool,
    /// When the batch was queued, which its publisher's deadline runs from.
    queued: tokio::time::Instant,
    /// Where openraft applied the batch, or why it did not.
    answer: oneshot::Sender<Result<Span, Unacknowledged>>,
}

impl Proposal {
    #[cfg(test)]
    pub(super) fn commands(&self) -> &[Command] {
        &self.commands
    }

    /// The offset a conditional batch's first record must land at.
    fn expected(&self) -> Option<u64> {
        self.commands.first().and_then(|command| command.expected)
    }
}

/// The publisher's side of a queued batch. `W` is a token's future.
pub(crate) struct Waiting<W = WrittenAt> {
    pub(super) ack: AckAt,
    pub(super) heard: Heard,
    pub(super) records: u64,
    /// `None` for a batch of one record, where `last` is also the first.
    pub(super) first: Option<W>,
    pub(super) last: W,
    pub(super) answer: oneshot::Receiver<Result<Span, Unacknowledged>>,
}

/// Split `batch` into what is queued and what its publisher waits on.
///
/// The tokens are made here, once per call, and a batch is never proposed
/// twice: a second attempt could land beside the first. The first and the
/// last record each carry one, because one record's index says nothing
/// certain about another's.
///
/// With `whole`, a batch of several records goes as one entry
/// ([`Command::packed`]): it commits or is cut whole, a conditional one is
/// decided once at the entry's base offset, and an idempotent one is held
/// or not as a unit. Only a leader whose fleet finalized
/// `raft_batch_entries` passes it. Without it a plain batch goes as an
/// entry per record, and a conditional or idempotent batch of several
/// records is refused with [`CommitError::NotAppended`]: an entry per
/// record could commit only some of them. A Kafka producer's records, each
/// a batch of its own, go as an entry per record either way.
pub(crate) fn split(batch: Batch, whole: bool) -> Result<(Proposal, Waiting), CommitError> {
    let Batch {
        records,
        ack,
        term,
        producer,
        expected,
        trim,
        commit,
        publisher,
    } = batch;
    let count = records.len();
    if count == 0 {
        return Err(lost(EMPTY));
    }
    // Checked again in `queued`, but here before a command is built.
    within_records(count)?;
    // A trim is one entry, so its index alone says whether it landed where
    // expected. A trim with no expected offset is retention's: its floor is
    // at or below the tail it was proposed at, so below any index it can
    // take.
    if (expected.is_some() || trim.is_some()) && producer.is_some() || trim.is_some() && count != 1
    {
        return Err(lost(CONDITIONAL_SHAPE));
    }
    // A conditional write is sent expecting the leader's last log id, which
    // names a term.
    if expected.is_some() && term.is_none() {
        return Err(lost(NO_TERM));
    }
    // A commit is one record, so it lands whole or not at all.
    if commit && (count != 1 || producer.is_some() || trim.is_some()) {
        return Err(lost(CONDITIONAL_SHAPE));
    }
    let per_record = producer.is_some_and(|producer| producer.per_record);
    let first = producer.map(
        |Sequenced {
             producer_id,
             sequence,
             ..
         }| ProducerMark {
            producer_id,
            sequence,
        },
    );
    let several = count > 1 && !per_record;
    if several && !whole && (expected.is_some() || first.is_some()) {
        return Err(CommitError::NotAppended {
            what: "write",
            detail: NO_BATCH_ENTRIES,
        });
    }
    if several && whole {
        let packed = pack(records, publisher.as_deref())?;
        let command = Command {
            offset_rule: false,
            timestamp_micros: packed.timestamp_micros,
            payload: packed.body,
            producer: first,
            expected,
            trim: None,
            commit: false,
            group: false,
            publisher: None,
            headers: None,
            written: None,
            packed: packed.count,
        };
        let (mut proposal, waiting) = queued(vec![command], Vec::new(), term, packed.bytes, ack)?;
        proposal.holds = Holds {
            trim: false,
            headers: packed.headers,
        };
        return Ok((proposal, waiting));
    }
    let mut bytes = 0;
    // Each record stores the publisher; the last takes it, so a batch of
    // one copies nothing.
    let mut publisher = publisher;
    let mut headers = false;
    let commands: Vec<Command> = records
        .into_iter()
        .zip(0u64..)
        .map(|(record, index)| {
            let publisher = match index as usize + 1 == count {
                true => publisher.take(),
                false => publisher.clone(),
            };
            bytes += record.payload.len() + record.headers.as_ref().map_or(0, Bytes::len);
            headers |= record.headers.is_some();
            Command {
                offset_rule: false,
                packed: 0,
                timestamp_micros: record.timestamp_micros,
                payload: record.payload,
                // Past the first record only a per-record producer's,
                // each the batch at its own sequence.
                producer: first.map(|first| ProducerMark {
                    sequence: first.sequence + index,
                    ..first
                }),
                expected,
                trim,
                commit,
                group: false,
                publisher,
                headers: record.headers.map(Box::new),
                written: None,
            }
        })
        .collect();
    let (mut proposal, waiting) = queued(commands, Vec::new(), term, bytes, ack)?;
    proposal.holds = Holds {
        trim: trim.is_some(),
        headers,
    };
    Ok((proposal, waiting))
}

/// A batch's records packed for one entry, with what the proposer counts
/// of them.
struct Packed {
    body: Bytes,
    count: u32,
    /// The first record's time, which the entry's own header carries.
    timestamp_micros: u64,
    /// The records' payload and headers bytes, as the drain counts them.
    bytes: usize,
    /// Whether any packed record carries a key or headers block.
    headers: bool,
}

/// Pack `records`, each stored with `publisher`. One buffer for the whole
/// batch: its bytes are copied once here and written from it as they are.
/// A batch past what one entry may hold is refused before it takes an
/// index.
fn pack(records: Vec<Record>, publisher: Option<&[u8]>) -> Result<Packed, CommitError> {
    let bytes: usize = records
        .iter()
        .map(|record| record.payload.len() + record.headers.as_ref().map_or(0, Bytes::len))
        .sum();
    let encoded = packed_bytes(records.len(), bytes, publisher);
    if encoded > wire::MAX_RECORD_BYTES {
        return Err(CommitError::TooLarge {
            bytes: encoded,
            max: wire::MAX_RECORD_BYTES,
        });
    }
    let timestamp_micros = records.first().map_or(0, |record| record.timestamp_micros);
    let headers = records.len() * FRAME_RECORD_HEADER_LEN as usize;
    let mut packed = PackedRecords::with_capacity(records.len(), encoded - headers);
    let mut has_headers = false;
    for record in &records {
        has_headers |= record.headers.is_some();
        packed.push(
            record.timestamp_micros,
            &record.payload,
            record.headers.as_deref(),
            publisher,
        );
    }
    let (count, body) = packed.finish();
    Ok(Packed {
        body,
        count,
        timestamp_micros,
        bytes,
        headers: has_headers,
    })
}

/// Whether `records` records holding `bytes` of payload and headers fit one
/// entry, each stored with `publisher`. A small record's own header can take
/// more room than its payload, so `bytes` alone does not say.
pub fn fits_one_entry(records: usize, bytes: usize, publisher: Option<&[u8]>) -> bool {
    packed_bytes(records, bytes, publisher) <= wire::MAX_RECORD_BYTES
}

/// Each packed record is its frame record header, then its headers, payload
/// and publisher, the publisher's length byte last.
fn packed_bytes(records: usize, bytes: usize, publisher: Option<&[u8]>) -> usize {
    let per_record = FRAME_RECORD_HEADER_LEN as usize + publisher.map_or(0, |p| p.len() + 1);
    bytes + records * per_record
}

/// The same for consumer-group writes: one entry each, its payload the
/// encoded [`felix_broker::GroupEntry`], stored with the log's group mark.
/// They are one write, so openraft appends all of them at consecutive
/// indexes or none. Acknowledged once written; the caller waits for the
/// apply.
pub(crate) fn split_group(
    entries: Vec<Bytes>,
    timestamp_micros: u64,
    term: u64,
) -> Result<(Proposal, Waiting), CommitError> {
    let bytes = entries.iter().map(Bytes::len).sum();
    let commands = entries
        .into_iter()
        .map(|payload| Command {
            offset_rule: false,
            packed: 0,
            timestamp_micros,
            payload,
            producer: None,
            expected: None,
            trim: None,
            commit: false,
            group: true,
            publisher: None,
            headers: None,
            written: None,
        })
        .collect();
    queued(commands, Vec::new(), Some(term), bytes, AckAt::Written)
}

/// The offset-rule marker, appended only while this member leads `term`.
/// Acknowledged once written; whether it took is read from the apply.
pub(crate) fn split_marker(term: u64) -> Result<(Proposal, Waiting), CommitError> {
    queued(
        vec![Command::offset_rule_marker()],
        Vec::new(),
        Some(term),
        0,
        AckAt::Written,
    )
}

/// The same for a cache shard's writes, whose caller waits for the commit.
///
/// With `one_entry`, which only a leader whose fleet finalized
/// `raft_cache_batch_entries` passes, the writes share one entry with every
/// other such write drained with them ([`pack_cache`]), so they are
/// answered when that entry is applied. Without it each write is an entry
/// and the batch is acknowledged once written. A batch past what one
/// entry may hold is refused before it takes an index.
pub(crate) fn split_cache(
    writes: Vec<Unstamped>,
    one_entry: bool,
) -> Result<(Proposal, Waiting), CommitError> {
    let bytes = writes.iter().map(Unstamped::packed_bytes).sum();
    if one_entry && writes.len() > 1 && bytes > wire::MAX_RECORD_BYTES {
        return Err(CommitError::TooLarge {
            bytes,
            max: wire::MAX_RECORD_BYTES,
        });
    }
    let commands = writes
        .iter()
        .map(|_| Command {
            offset_rule: false,
            packed: 0,
            timestamp_micros: 0,
            payload: Bytes::new(),
            producer: None,
            expected: None,
            trim: None,
            commit: false,
            group: false,
            publisher: None,
            headers: None,
            written: None,
        })
        .collect();
    let (mut proposal, mut waiting) = queued(commands, writes, None, bytes, AckAt::Written)?;
    if one_entry {
        proposal.one_entry = true;
        waiting.records = 1;
        // A packed entry carries no token, so the answer comes at the
        // apply, which the caller waits for anyway.
        waiting.heard = Heard::Applied;
    }
    Ok((proposal, waiting))
}

/// A cache shard's stamped writes as one entry: the writes packed in a
/// frame's record layout, each with its own stamp. Write `p` takes the
/// entry's base offset plus `p`, applied or refused. Their tokens go: the
/// writes are answered at the apply.
fn pack_cache(commands: Vec<Command>) -> Command {
    let bytes = commands.iter().map(|command| command.payload.len()).sum();
    let mut packed = PackedRecords::with_capacity(commands.len(), bytes);
    for command in &commands {
        packed.push(command.timestamp_micros, &command.payload, None, None);
    }
    let (count, payload) = packed.finish();
    Command {
        offset_rule: false,
        packed: count,
        timestamp_micros: commands
            .first()
            .map_or(0, |command| command.timestamp_micros),
        payload,
        producer: None,
        expected: None,
        trim: None,
        commit: false,
        group: false,
        publisher: None,
        headers: None,
        written: None,
    }
}

fn queued(
    mut commands: Vec<Command>,
    unstamped: Vec<Unstamped>,
    term: Option<u64>,
    bytes: usize,
    ack: AckAt,
) -> Result<(Proposal, Waiting), CommitError> {
    let count = commands.len();
    if count == 0 {
        return Err(lost(EMPTY));
    }
    let records = commands.iter().map(|c| c.records() as usize).sum::<usize>();
    within_records(records)?;
    // Every write reaches the log through here. A record no append can
    // carry would be sent and refused forever, holding back every entry
    // after it, so it is refused before it takes an index.
    let largest = commands
        .iter()
        .map(wire::command_bytes)
        .chain(unstamped.iter().map(Unstamped::bytes))
        .max()
        .unwrap_or(0);
    if largest > wire::MAX_RECORD_BYTES {
        return Err(CommitError::TooLarge {
            bytes: largest,
            max: wire::MAX_RECORD_BYTES,
        });
    }
    let token = |command: &mut Command| {
        let (token, at) = WrittenToken::channel();
        command.written = Some(token);
        at
    };
    let first = (count > 1).then(|| token(&mut commands[0]));
    let last = token(&mut commands[count - 1]);
    let (answer, answered) = oneshot::channel();
    Ok((
        Proposal {
            commands,
            unstamped,
            holds: Holds::default(),
            term,
            bytes,
            records,
            one_entry: false,
            queued: tokio::time::Instant::now(),
            answer,
        },
        Waiting {
            ack,
            heard: Heard::Written,
            records: count as u64,
            first,
            last,
            answer: answered,
        },
    ))
}

/// Refuse a batch of more records than [`MAX_BATCH_RECORDS`]. Each record
/// takes an offset, and the offset bucket bounds the burst only for takes
/// of at most its capacity.
pub(super) fn within_records(records: usize) -> Result<(), CommitError> {
    match records > MAX_BATCH_RECORDS {
        true => Err(CommitError::TooManyRecords {
            records,
            max: MAX_BATCH_RECORDS,
        }),
        false => Ok(()),
    }
}

/// The batches of one call, in queue order.
pub(super) struct Drain {
    pub(super) commands: Vec<Command>,
    pub(super) unstamped: Vec<Unstamped>,
    /// The term every batch of the call was admitted at.
    pub(super) term: Option<u64>,
    /// Each batch's record count and where its answer goes.
    pub(super) answers: Vec<(usize, oneshot::Sender<Result<Span, Unacknowledged>>)>,
    /// Set when the call is one conditional batch: the offset its first
    /// record must land at.
    pub(super) expected: Option<u64>,
    /// The batches' payload bytes.
    pub(super) bytes: usize,
    /// Set when the call is cache writes that go as one entry.
    pub(super) one_entry: bool,
    /// When the first batch, the oldest, was queued.
    pub(super) queued: tokio::time::Instant,
    /// [`Holds`] of any of the batches.
    pub(super) holds: Holds,
}

/// A drain's call as the publish task carries it to the write.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Call {
    Plain,
    /// [`Drain::expected`].
    Conditional(u64),
    /// [`Drain::one_entry`].
    OneEntry,
}

impl Call {
    fn expected(self) -> Option<u64> {
        match self {
            Self::Conditional(expected) => Some(expected),
            Self::Plain | Self::OneEntry => None,
        }
    }
}

/// Take `first` and what is queued behind it, up to [`DRAIN_BYTES`] and
/// [`DRAIN_RECORDS`]. A batch that would pass either, or that was admitted
/// at another term than `first`, is left in `held`, to start the next
/// drain, so it keeps its place.
///
/// A conditional batch is drained alone. Its precondition covers the whole
/// call: behind other batches it would be checked before their entries and
/// land past its offset, and ahead of them a mismatch would refuse them too.
/// Cache writes that go as one entry are drained only with each other.
pub(super) fn drain(
    first: Proposal,
    queue: &mut mpsc::UnboundedReceiver<Proposal>,
    held: &mut Option<Box<Proposal>>,
) -> Drain {
    let expected = first.expected();
    let term = first.term;
    let one_entry = first.one_entry;
    let queued = first.queued;
    let mut bytes = first.bytes;
    let mut records = first.records;
    let mut holds = first.holds;
    let mut commands = first.commands;
    let mut unstamped = first.unstamped;
    let mut answers = vec![(commands.len(), first.answer)];
    while expected.is_none()
        && let Ok(next) = queue.try_recv()
    {
        if next.expected().is_some()
            || next.term != term
            || next.one_entry != one_entry
            || bytes + next.bytes > DRAIN_BYTES
            || records + next.records > DRAIN_RECORDS
        {
            // Boxed: the publish task keeps it across every wait.
            *held = Some(Box::new(next));
            break;
        }
        bytes += next.bytes;
        holds.trim |= next.holds.trim;
        holds.headers |= next.holds.headers;
        records += next.records;
        answers.push((next.commands.len(), next.answer));
        commands.extend(next.commands);
        unstamped.extend(next.unstamped);
    }
    Drain {
        commands,
        unstamped,
        term,
        answers,
        expected,
        bytes,
        one_entry,
        queued,
        holds,
    }
}

/// Hand a shard's queued batches to its group, in the order they were
/// queued, until `stop` or until the queue's sender is gone.
///
/// Everything queued when the task looks goes down in one call, up to
/// the drain bounds, so batches that arrive while an append runs share
/// the next one. The task does not wait for a
/// call's entries to commit before it makes the next: openraft takes calls
/// in the order they are made. It does not hand on answers either: each
/// batch is answered by its [`Respond`]ers, on the task that applies it, so
/// a drain wakes this task once.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn run(
    raft: Raft<ShardTypes, Machine>,
    pace: Arc<Pace>,
    mut queue: mpsc::UnboundedReceiver<Proposal>,
    stop: CancellationToken,
    calls: Arc<AtomicU64>,
    lease: Lease,
    mut stamper: Option<Stamper>,
    mut log: Box<ProposeLog>,
) {
    let mut held: Option<Box<Proposal>> = None;
    loop {
        let first = match held.take() {
            Some(first) => *first,
            None => tokio::select! {
                biased;
                () = stop.cancelled() => return,
                next = queue.recv() => match next {
                    Some(proposal) => proposal,
                    None => return,
                },
            },
        };
        let Drain {
            mut commands,
            unstamped,
            term,
            answers,
            expected,
            bytes,
            one_entry,
            queued,
            holds,
        } = drain(first, &mut queue, &mut held);
        // One word across the waits below, which every group's task keeps.
        let call = match (expected, one_entry) {
            (Some(expected), _) => Call::Conditional(expected),
            (None, true) => Call::OneEntry,
            (None, false) => Call::Plain,
        };
        felix_storage::hops::mark(felix_storage::hops::Stage::Dequeued);
        // Every entry of a cache shard is a stamped command, and a stream's
        // are raw records. A mix would stamp the wrong entries and append
        // ones no member can apply. A cache write names no term: it is
        // written in the one its stamp is for.
        let stamped = if stamper.is_some() { commands.len() } else { 0 };
        if unstamped.len() != stamped || (stamper.is_some() && term.is_some()) {
            tracing::error!(
                entries = commands.len(),
                cache_writes = unstamped.len(),
                "a drain mixed stream and cache writes"
            );
            for (_, to) in answers {
                let _ = to.send(Err(not_a_stream().into()));
            }
            continue;
        }
        // The append writes these markers on the Raft core if nothing has,
        // and a slow sync there stops the heartbeats (#4103). Whatever the
        // metrics say about leading: they lag a member just elected.
        if log.raft_log.marks_due(holds.trim, holds.headers)
            && until_stopped(
                Box::pin(log.raft_log.mark_ahead(holds.trim, holds.headers)),
                &stop,
            )
            .await
            .is_none()
        {
            return;
        }
        let leading = leads(&raft);
        if leading {
            pace.wrote();
            // Held or paced here, off the Raft core, so the core keeps
            // sending heartbeats. Followers append what they are sent.
            if log.store.admission_due()
                && until_stopped(
                    Box::pin(log.store.admit(bytes as u64, queued, replicated(&raft))),
                    &stop,
                )
                .await
                .is_none()
            {
                return;
            }
        }
        // The restore time line needs the offset rate capped here, at
        // propose, and nowhere else: blanks, trims and membership take no
        // offsets and never wait. A write bound to a term is charged to that
        // term's bucket whatever openraft's metrics say, since openraft
        // appends it only in that term. A write with no term is charged
        // while the metrics say this member leads.
        let count = offset_bucket::offsets_taken(&commands);
        if count > 0
            && (term.is_some() || leading)
            && until_stopped(
                Box::pin(rate_cap(&raft, &mut log.bucket, term, count, &pace)),
                &stop,
            )
            .await
            .is_none()
        {
            return;
        }
        // The renewal and the write are boxed: inline they are most of this
        // future, which every group keeps for its life, idle or not. One
        // allocation per drained batch is the price.
        if until_stopped(Box::pin(lease.renew(&raft)), &stop)
            .await
            .is_none()
        {
            return;
        }
        // Stamped after the renewal, which can take a whole lease.
        let term = match &mut stamper {
            None => term,
            Some(stamper) => match stamper.stamp(&mut commands, unstamped) {
                Some(term) => Some(term),
                None => {
                    for (_, to) in answers {
                        let _ = to.send(Err(lost(NOT_LEADING).into()));
                    }
                    continue;
                }
            },
        };
        #[cfg(test)]
        if let Some(stamper) = &stamper {
            stamper.gate.stamped.fetch_add(1, Ordering::Relaxed);
            drop(stamper.gate.shut.lock().await);
        }
        #[cfg(feature = "testing")]
        if until_stopped(super::write_hold::until_released(&pace.shard), &stop)
            .await
            .is_none()
        {
            return;
        }
        if matches!(call, Call::Conditional(_))
            && until_stopped(Box::pin(log.caught_up(&raft, lease.length)), &stop)
                .await
                .is_none()
        {
            return;
        }
        calls.fetch_add(1, Ordering::Relaxed);
        // Packed after the stamps, which each write keeps.
        let responders = if call == Call::OneEntry && commands.len() > 1 {
            commands = vec![pack_cache(commands)];
            respond_shared(answers, term.is_some())
        } else {
            respond(answers, term.is_some())
        };
        // A write cut short by `stop` drops its responders, which answer
        // their batches as stopped.
        let Some(sent) = until_stopped(
            Box::pin(write(
                &raft,
                commands,
                responders,
                term,
                call.expected().map(|expected| (expected, &log.store)),
            )),
            &stop,
        )
        .await
        else {
            return;
        };
        felix_storage::hops::mark(felix_storage::hops::Stage::Proposed);
        if let Err(fatal) = sent {
            // openraft dropped the call, and with it the responders, which
            // answer every batch as stopped.
            tracing::warn!(error = %fatal, "a stopped Raft group took no write");
        }
    }
}

/// Wait until the leader's offset bucket takes `count` offsets, and take
/// them. The term is the write's, or openraft's for a write with none, so a
/// new term starts a new bucket.
async fn rate_cap(
    raft: &Raft<ShardTypes, Machine>,
    bucket: &mut OffsetBucket,
    term: Option<u64>,
    count: u64,
    #[cfg_attr(not(test), allow(unused_variables))] pace: &Pace,
) {
    use openraft::async_runtime::watch::WatchReceiver;
    let term = term.unwrap_or_else(|| raft.metrics().borrow_watched().current_term);
    while let Some(wait) = bucket.wait(term, count, tokio::time::Instant::now()) {
        #[cfg(test)]
        pace.offsets_paced.fetch_add(1, Ordering::Relaxed);
        tokio::time::sleep(wait).await;
    }
    bucket.take(count);
}

/// The shard's log as the propose task reads it. Boxed, so the task's
/// future, which every group keeps, stays small.
pub(crate) struct ProposeLog {
    pub(crate) store: FrameStore,
    /// The log openraft appends to, for its root's markers.
    pub(crate) raft_log: RaftLog<ShardTypes, ShardCodec, FrameStore>,
    pub(crate) positions: watch::Receiver<LogPositions>,
    pub(crate) bucket: OffsetBucket,
}

impl ProposeLog {
    /// Wait, for up to `patience`, until the log holds every entry openraft
    /// does, so [`expected_last`] reads the next offset from the log instead
    /// of guessing one per entry still in flight. Past the offset-rule
    /// marker a trim or blank in flight takes no offset, and the guess would
    /// refuse a conditional batch at the right one. openraft's last entry is
    /// read through its core, behind every write this task already handed
    /// it; its metrics can lag those. Given up on, the guess stands: a wrong
    /// one only refuses.
    async fn caught_up(&mut self, raft: &Raft<ShardTypes, Machine>, patience: Duration) {
        let wait = async {
            let last = raft
                .with_raft_state(|state| state.log_ids.last().map(|id| id.index))
                .await;
            let Ok(Some(last)) = last else {
                return;
            };
            while self.store.next_position().0 <= Index::new(last) {
                if self.positions.changed().await.is_err() {
                    return;
                }
            }
        };
        let _ = tokio::time::timeout(patience, wait).await;
    }
}

/// Hand `commands` to openraft, in order, as one write, each with the
/// responder at its place. With a term, the
/// write is appended only if this member still leads that term, which
/// openraft checks as it appends: what was stamped or admitted at one term
/// never lands in another. openraft admits or refuses the write whole, for
/// the term and for its lease alike, and appends it at consecutive indexes.
///
/// A conditional batch (`expected`, with the leader's log) is also appended
/// only if the leader's last log id is the one [`expected_last`] resolves,
/// which openraft checks in the same step: exactly when its first record
/// would land at `expected`. Otherwise nothing is appended and the batch is
/// refused with the log id there.
pub(super) async fn write(
    raft: &Raft<ShardTypes, Machine>,
    commands: Vec<Command>,
    responders: Vec<Respond<ClientWriteResult<ShardTypes>>>,
    term: Option<u64>,
    expected: Option<(u64, &FrameStore)>,
) -> Result<(), Fatal<ShardTypes>> {
    debug_assert_eq!(commands.len(), responders.len());
    let option = match term {
        Some(term) => WriteOption::expect_leader(term),
        None => WriteOption::default(),
    };
    let option = match (term, expected) {
        (Some(term), Some((expected, log))) => {
            option.with_last_log_id(expected_last(term, expected, log.next_position()))
        }
        _ => option,
    };
    let writes = commands.into_iter().zip(responders.into_iter().map(Some));
    raft.write_many(writes).with_option(option).await
}

/// The last log id a leader of `term` has when its next entry lands at
/// `expected`, from its log's next index and offset, `next`. Offsets are
/// not indexes (a re-form's gap, a snapshot's end, blanks past the
/// offset-rule marker), so the entry is found through the log: the one
/// before `next` when the log ends at `expected`. The propose task first
/// waits for the log to hold what openraft does ([`ProposeLog::caught_up`]).
/// Should that wait give up, past the log's end this counts one offset for
/// each entry openraft holds that the log does not yet; a guess that is
/// wrong only refuses the batch, and the log's own check at the offset
/// (`blank_at`) still stops a batch at the wrong place. A leader
/// appends a blank of its own term before it takes any write, so its last
/// entry is of its own term and the index decides.
///
/// Below the log's end, or with no entry before `expected`, no last log id
/// can match: term 0 is never a leader's.
pub(super) fn expected_last(
    term: u64,
    expected: u64,
    (next_index, next_offset): (Index, Offset),
) -> LogIdOf<ShardTypes> {
    let never = LogIdOf::<ShardTypes>::new(0_u64.into(), 0);
    let Some(ahead) = expected.checked_sub(next_offset) else {
        return never;
    };
    // An offset no log reaches, such as `u64::MAX`, overflows once indexes
    // run ahead of offsets.
    match next_index
        .get()
        .checked_add(ahead)
        .and_then(|end| end.checked_sub(1))
    {
        Some(index) => LogIdOf::<ShardTypes>::new(term.into(), index),
        None => never,
    }
}

/// Run `work` until it ends, or return `None` on `stop`.
async fn until_stopped<T>(work: impl Future<Output = T>, stop: &CancellationToken) -> Option<T> {
    tokio::select! {
        biased;
        () = stop.cancelled() => None,
        done = work => Some(done),
    }
}

/// openraft's write lease, as the publish task has to mind it.
///
/// openraft refuses a write when no majority has answered the leader for
/// its lease, which is the longest election timeout. It does not wait for
/// commit. An idle group heartbeats about that far apart, so its first
/// write after a pause could be refused. The task therefore asks for a
/// heartbeat first and waits for the answer, for up to one lease. The
/// batches behind wait with it in the queue, so nothing is proposed twice
/// and nothing changes place. A write that is refused all the same was not
/// appended. It is not sent again: later calls may be on their way, and it
/// would land behind them.
#[derive(Clone, Copy)]
pub(crate) struct Lease {
    /// openraft's lease: `election_max`.
    pub(crate) length: Duration,
    /// How often the heartbeat is asked for again while no majority has
    /// answered. One can be lost.
    pub(crate) again: Duration,
}

impl Lease {
    /// Whether a majority's last answer is old enough that a write sent
    /// now could find the lease lapsed. Half the lease leaves room for the
    /// write to reach the group. A busy leader is answered every heartbeat
    /// and never gets here, and a leader that is the only voter needs no
    /// answer.
    fn stale(&self, raft: &Raft<ShardTypes, Machine>) -> bool {
        use openraft::Instant as _;
        use openraft::async_runtime::watch::WatchReceiver;
        let metrics = raft.metrics();
        let metrics = metrics.borrow_watched();
        if metrics.state != ServerState::Leader {
            return false;
        }
        let voters = metrics.membership_config.membership().voter_ids();
        if voters.take(2).count() < 2 {
            return false;
        }
        metrics
            .last_quorum_acked
            .is_none_or(|acked| acked.elapsed() >= self.length / 2)
    }

    /// Returns once a majority has answered lately enough, or after one
    /// lease of asking. The write is sent either way: with no majority in
    /// reach openraft refuses it, and nothing is appended.
    async fn renew(&self, raft: &Raft<ShardTypes, Machine>) {
        use openraft::async_runtime::watch::WatchReceiver;
        let mut metrics = raft.metrics();
        let answered = async {
            while self.stale(raft) && raft.trigger().heartbeat().await.is_ok() {
                let changed =
                    async { while self.stale(raft) && metrics.changed().await.is_ok() {} };
                let _ = tokio::time::timeout(self.again, changed).await;
            }
        };
        let _ = tokio::time::timeout(self.length, answered).await;
    }
}

/// Whether the group has another voter. Only then does a leader pace its
/// writes: pacing protects heartbeats and the quorum, and a lone voter has
/// neither.
fn replicated(raft: &Raft<ShardTypes, Machine>) -> bool {
    use openraft::async_runtime::watch::WatchReceiver;
    let metrics = raft.metrics();
    let metrics = metrics.borrow_watched();
    metrics
        .membership_config
        .membership()
        .voter_ids()
        .take(2)
        .count()
        > 1
}

fn leads(raft: &Raft<ShardTypes, Machine>) -> bool {
    use openraft::async_runtime::watch::WatchReceiver;
    raft.metrics().borrow_watched().state == ServerState::Leader
}

/// One responder per record of a call, in order, each batch's tied to
/// its answer. `bound` says the call names a term.
pub(super) fn respond(
    answers: Vec<(usize, oneshot::Sender<Result<Span, Unacknowledged>>)>,
    bound: bool,
) -> Vec<Respond<ClientWriteResult<ShardTypes>>> {
    let mut responders = Vec::with_capacity(answers.iter().map(|(records, _)| records).sum());
    for (records, to) in answers {
        // `queued` refuses an empty batch; one here would get no responder
        // and be told it stopped.
        debug_assert!(records > 0);
        // A batch of one record is answered by that record's responder
        // alone, with nothing shared to count the rest in.
        if records == 1 {
            responders.push(Respond {
                tally: Tallied::One {
                    bound,
                    to: Some(to),
                },
                at: 0,
                outcome: write_outcome,
                done: false,
            });
            continue;
        }
        let tally = Arc::new(Mutex::new(Tally {
            entries: (0..records).map(|_| None).collect(),
            left: records,
            bound,
            to: Some(to),
        }));
        responders.extend((0..records).map(|at| Respond {
            tally: Tallied::Many(Arc::clone(&tally)),
            at,
            outcome: write_outcome,
            done: false,
        }));
    }
    responders
}

/// The one responder of a call that went as one entry: its answer is every
/// batch's.
fn respond_shared(
    answers: Vec<(usize, oneshot::Sender<Result<Span, Unacknowledged>>)>,
    bound: bool,
) -> Vec<Respond<ClientWriteResult<ShardTypes>>> {
    vec![Respond {
        tally: Tallied::Shared {
            bound,
            to: answers.into_iter().map(|(_, to)| to).collect(),
        },
        at: 0,
        outcome: write_outcome,
        done: false,
    }]
}

/// openraft's answer for one record of a call. It goes straight to the
/// record's batch, on whatever task openraft answers on, which is the
/// task that applies the entry. A responder dropped unanswered, as a
/// stopped group drops them, answers its record as stopped.
pub(crate) struct Respond<T> {
    tally: Tallied,
    /// The record's place in its batch.
    at: usize,
    /// What openraft's answer, or none, says of the record. Takes the
    /// call's `bound`.
    outcome: fn(Option<T>, bool) -> Result<WrittenPoint, CommitError>,
    done: bool,
}

/// Where a record's answer goes.
enum Tallied {
    /// The only record of its batch: its answer is the batch's.
    One {
        bound: bool,
        to: Option<oneshot::Sender<Result<Span, Unacknowledged>>>,
    },
    /// One of several, counted with the rest.
    Many(Arc<Mutex<Tally>>),
    /// An entry that holds several batches whole: its answer is each one's.
    Shared {
        bound: bool,
        to: Vec<oneshot::Sender<Result<Span, Unacknowledged>>>,
    },
}

impl<T> Respond<T> {
    fn settle(&mut self, result: Option<T>) {
        self.done = true;
        match &mut self.tally {
            Tallied::One { bound, to } => {
                let applied = (self.outcome)(result, *bound);
                if let Some(to) = to.take() {
                    // The publisher may have stopped waiting.
                    let _ = to.send(told(std::iter::once(applied)));
                }
            }
            Tallied::Many(tally) => {
                let mut tally = tally.lock();
                let applied = (self.outcome)(result, tally.bound);
                settle_write(&mut tally, self.at, applied);
            }
            Tallied::Shared { bound, to } => {
                let applied = (self.outcome)(result, *bound);
                for to in to.drain(..) {
                    // The writer may have stopped waiting.
                    let _ = to.send(told(std::iter::once(applied.clone())));
                }
            }
        }
    }

    /// Whether this record's answer is counted with others of its batch.
    #[cfg(test)]
    pub(super) fn shares_a_tally(&self) -> bool {
        matches!(self.tally, Tallied::Many(_))
    }
}

impl<T> openraft::raft::responder::Responder<ShardTypes, T> for Respond<T>
where
    T: Send + 'static,
{
    fn on_complete(mut self, result: T) {
        self.settle(Some(result));
    }
}

impl<T> Drop for Respond<T> {
    fn drop(&mut self) {
        if !self.done {
            self.settle(None);
        }
    }
}

/// What a batch's records have been answered so far.
struct Tally {
    entries: Vec<Option<Result<WrittenPoint, CommitError>>>,
    left: usize,
    bound: bool,
    to: Option<oneshot::Sender<Result<Span, Unacknowledged>>>,
}

/// What openraft said of one record of a write call, or `None` for no
/// answer. `bound` says the call named a term.
fn write_outcome(
    result: Option<ClientWriteResult<ShardTypes>>,
    bound: bool,
) -> Result<WrittenPoint, CommitError> {
    match result {
        Some(Ok(applied)) => {
            felix_storage::hops::mark(felix_storage::hops::Stage::Applied);
            // The state machine answers where the entry starts and ends.
            Ok(WrittenPoint {
                point: LogPoint {
                    term: **applied.log_id.committed_leader_id(),
                    index: Index::new(applied.log_id.index),
                },
                base_offset: applied.data.base,
                next_offset: applied.data.end,
            })
        }
        // Refused before anything was appended: openraft answers an
        // appended entry only when it is applied, or with
        // `LogEntryDiscarded` when it is cut or purged, never on a
        // step-down.
        Some(Err(ClientWriteError::ForwardToLeader(forward))) => Err(lost(match forward.reason {
            ForwardReason::LeaseExpired => LEASE_LAPSED,
            _ if bound => OTHER_TERM,
            _ => NOT_LEADING,
        })),
        // The conditional batch did not match the log: nothing was appended.
        // `tail` here is one past `actual`'s index. `actual` may still be
        // queued for the log, so `deliver::mismatched` waits for it to
        // commit and only then reads the offset after it.
        Some(Err(ClientWriteError::PreconditionFailed(
            PreconditionFailed::LastLogIdMismatch {
                actual: Some(actual),
                ..
            },
        ))) => Err(CommitError::OffsetMismatch {
            tail: one_per_entry::offset_after(Index::new(actual.index)),
        }),
        Some(Err(ClientWriteError::PreconditionFailed(_))) => Err(lost(NO_TERM)),
        Some(Err(_)) => Err(lost(DISCARDED)),
        None => Err(stopped()),
    }
}

/// Note one record's answer, and once every record of the batch has one,
/// tell the batch.
fn settle_write(tally: &mut Tally, at: usize, applied: Result<WrittenPoint, CommitError>) {
    let Some(slot @ None) = tally.entries.get_mut(at) else {
        return;
    };
    *slot = Some(applied);
    tally.left -= 1;
    if tally.left > 0 {
        return;
    }
    let Some(to) = tally.to.take() else {
        return;
    };
    let told = told(tally.entries.drain(..).flatten());
    // The publisher may have stopped waiting.
    let _ = to.send(told);
}

/// A batch's answer from its records', in the order they went in.
fn told(
    entries: impl Iterator<Item = Result<WrittenPoint, CommitError>>,
) -> Result<Span, Unacknowledged> {
    let mut span: Result<Option<Span>, CommitError> = Ok(None);
    // One past the last record of the batch openraft applied.
    let mut written_end = None;
    for applied in entries {
        if let Ok(at) = &applied {
            written_end = Some(at.next_offset);
        }
        span = match (span, applied) {
            (Err(err), _) | (Ok(_), Err(err)) => Err(err),
            (Ok(None), Ok(at)) => Ok(Some(Span {
                first: at,
                last: at,
            })),
            (Ok(Some(span)), Ok(at)) => Ok(Some(Span {
                first: span.first,
                last: at,
            })),
        };
    }
    // openraft admits a call whole, but a leader that stops before the
    // call commits can leave the next leader only its start: the rest
    // is discarded. Some of a batch is then in the log when the rest
    // is not. No refusal's "nothing was written" holds for it, and the
    // records that were applied are committed.
    match (span, written_end) {
        (Ok(span), _) => span.ok_or_else(|| lost(EMPTY).into()),
        (Err(_), Some(end)) => Err(Unacknowledged {
            error: lost(IN_PART),
            written_end: Some(end),
        }),
        (Err(err), None) => Err(err.into()),
    }
}

/// Why this member no longer leads as a waiting publisher needs it to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Lost {
    /// Another member leads, or this one leads another term.
    Deposed,
    /// This member is standing for election. If it wins, it still appends
    /// what it was sent before.
    Electing,
    /// The group's core has stopped, as it does on a storage error.
    Stopped,
}

/// Whether this member still leads, as a waiting publisher asks it.
pub(crate) trait Leading: Send {
    /// Returns once this member is not the leader, or, with a term, not the
    /// leader of that term, and says why.
    fn lost(&mut self, term: Option<u64>) -> impl Future<Output = Lost> + Send;
}

/// What a publisher is told when its member stops leading, while a batch
/// openraft has not answered may still be appended (`unwritten`) or after
/// it was written.
fn unled(why: Lost, unwritten: bool) -> CommitError {
    match why {
        Lost::Stopped => stopped(),
        Lost::Electing if unwritten => lost(ELECTING),
        Lost::Deposed | Lost::Electing => lost(NOT_LEADING),
    }
}

/// Wait for what `waiting.ack` asks for and say where the batch landed.
///
/// A token has no bound of its own, so every wait here also ends on
/// openraft's answer, on this member no longer leading, and on `stop`. An
/// error means the outcome is unknown, never that the batch is absent: it
/// may be in the log and may commit. Once the batch is known written, the
/// error says how far.
#[cfg(test)]
pub(crate) async fn acknowledged<W: Future<Output = Option<WrittenPoint>> + Send>(
    waiting: Waiting<W>,
    positions: watch::Receiver<LogPositions>,
    flush_waiters: Waiters<(u64, Index)>,
    leading: impl Leading,
    stop: CancellationToken,
) -> Result<Written, Unacknowledged> {
    acknowledged_holding(waiting, (), positions, flush_waiters, leading, stop).await
}

/// [`acknowledged`], dropping `hold` as soon as the batch is reported written
/// on this leader's log (or refused, lost, or stopped), before waiting for a
/// local flush.
pub(crate) async fn acknowledged_holding<
    W: Future<Output = Option<WrittenPoint>> + Send,
    H: Send,
>(
    waiting: Waiting<W>,
    hold: H,
    positions: watch::Receiver<LogPositions>,
    flush_waiters: Waiters<(u64, Index)>,
    mut leading: impl Leading,
    stop: CancellationToken,
) -> Result<Written, Unacknowledged> {
    let Waiting {
        ack,
        heard,
        records,
        first,
        last,
        mut answer,
    } = waiting;
    // Applied means committed: on a majority's disks, which is more than
    // either acknowledgement asks of this one.
    let committed = |answered: Result<Result<Span, Unacknowledged>, oneshot::error::RecvError>|
     -> Result<Written, Unacknowledged> {
        let span = answered.unwrap_or_else(|_| Err(stopped().into()))?;
        span.written(records)
            .map_err(|err| Unacknowledged::from(err).reaching(span.end()))
    };
    if heard == Heard::Applied {
        tokio::select! {
            biased;
            answered = &mut answer => return committed(answered),
            // Answered below, from the write if it was seen.
            _ = leading.lost(None) => {}
            () = stop.cancelled() => {}
        }
    }
    let written = async {
        let last = last.await?;
        let first = match first {
            Some(first) => first.await?,
            None => last,
        };
        Some(Span { first, last })
    };
    let span = tokio::select! {
        biased;
        answered = &mut answer => return committed(answered),
        span = written => {
            felix_storage::hops::mark(felix_storage::hops::Stage::WrittenSeen);
            span
        }
        why = leading.lost(None) => return Err(unled(why, true).into()),
        () = stop.cancelled() => return Err(stopped().into()),
    };
    // Release the caller's hold (such as a publish lane) as soon as the batch
    // is written locally or openraft answered, before any local flush wait.
    drop(hold);
    let Some(span) = span else {
        // No append reported the batch: refused, dropped, or its append
        // failed. openraft says which, through the batch's responders.
        return tokio::select! {
            biased;
            answered = &mut answer => committed(answered),
            why = leading.lost(None) => Err(unled(why, false).into()),
            () = stop.cancelled() => Err(stopped().into()),
        };
    };
    let written = match span.written(records) {
        Ok(written) => written,
        // Tokens exist only for the first and last record. A call is
        // appended as one run, so this is not expected, but openraft's
        // answer says how far the batch was written either way.
        Err(_) => {
            let told = tokio::select! {
                biased;
                answered = &mut answer => committed(answered),
                why = leading.lost(None) => Err(unled(why, false).into()),
                () = stop.cancelled() => Err(stopped().into()),
            };
            return told.map_err(|err| err.reaching(span.end()));
        }
    };
    if ack == AckAt::Written {
        return Ok(written);
    }
    // A later term at the flushed position means another leader wrote
    // there, and whether this batch is still under it is not known here.
    let last = span.last.point;
    let flushed = async {
        let reached = |at: &LogPositions| {
            at.flushed.filter(|flushed| {
                flushed.term > last.term
                    || (flushed.term == last.term && flushed.index >= last.index)
            })
        };
        let key = (last.term, last.index);
        let at = flush_waiters
            .wait_for(&positions, key, reached)
            .await
            .ok()?;
        Some(at.term)
    };
    let flushed = tokio::select! {
        biased;
        answered = &mut answer => committed(answered),
        term = flushed => match term {
            Some(term) if term == last.term => Ok(written),
            Some(_) => Err(lost(NOT_LEADING).into()),
            None => Err(stopped().into()),
        },
        why = leading.lost(Some(last.term)) => Err(unled(why, false).into()),
        () = stop.cancelled() => Err(stopped().into()),
    };
    flushed.map_err(|err: Unacknowledged| err.reaching(written.end))
}
