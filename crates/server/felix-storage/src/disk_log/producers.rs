//! Each idempotent producer's place in a shard's log, derived from the log.
//!
//! A producer's batches are stored with marks (`RecordMark`): the first record
//! names the producer, the sequence and the batch length, and the rest say
//! they continue it. On a Raft log a batch of several records is one batch
//! entry, read as the same marks. Replaying the marks gives, per producer,
//! the newest sequence held and where its recent batches landed. Because the
//! marks are in the records, every replica that holds a batch knows whose it
//! is, so a promoted leader, a move's destination and a restarted broker all
//! answer a re-send the way the leader that took it would have.
//!
//! What is remembered is a function of the log alone: a producer is known
//! while one of its batches is still in the log, and forgotten once retention
//! has removed them all or it is the least recently written of more than
//! [`MAX_PRODUCERS`]. A producer retention forgot keeps a [`Tombstone`]
//! with its newest sequence, so its re-send is refused rather than taken as
//! a new producer's. The snapshot written at each rollover only saves
//! rescanning sealed segments on open; losing it costs a longer open, never
//! an answer. See `docs/storage-format.md`, "Producer state".
//!
//! Each remembered batch also keeps a [`PayloadDigest`] of its payloads,
//! computed from the records as they are observed, so a leader can tell a
//! re-send from a different batch reusing the sequence.
//!
//! Builds before batch entries wrote any batch of several records as pieces,
//! cut by a leader change or not. Their tables stay in the saved layouts, always
//! written empty, and state that holds one is refused when read
//! ([`StateRefused::HoldsCut`]).

use felix_common::random::HashMap;
use std::collections::{BTreeSet, VecDeque};
use std::fmt;
use std::ops::RangeInclusive;
use std::path::{Path, PathBuf};

use super::segments::SegmentSet;
use crate::encryption::{OpenKeyring, open_whole_file, seal_whole_file};
use crate::log::{Offset, PayloadDigest, ProducerBatch, RecordMark};
use crate::metrics_names;
use crate::segment::{ReadBudget, TrimRecords};

/// Batches remembered per producer. A re-send follows its original closely, so
/// this covers a producer's in-flight pipeline rather than its history.
pub(crate) const WINDOW: usize = 64;

/// Producers remembered per shard. Past this the one whose newest batch is
/// oldest is forgotten, and its next batch is refused as unknown.
pub(crate) const MAX_PRODUCERS: usize = 4096;

/// Where a producer's batch stands in the log.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProducerSequence {
    /// The log holds no batch from this producer.
    Unknown,
    /// The next batch this producer owes.
    Next,
    /// Already held, at these offsets (inclusive). `digest` is `None` for a
    /// batch known only from a snapshot written before digests were kept.
    Held {
        first: Offset,
        last: Offset,
        digest: Option<PayloadDigest>,
    },
    /// The batch at the tail, of which only the first `held` of `len` records
    /// arrived: a leader that stopped partway through writing or shipping it.
    /// `digest` covers the `held` records, and is `None` as for [`Self::Held`].
    Partial {
        first: Offset,
        held: u32,
        len: u32,
        digest: Option<PayloadDigest>,
    },
    /// Past the next expected: batches in between never arrived.
    Gap { expected: u64 },
    /// Older than the batches still remembered.
    Expired,
    /// The producer was forgotten and only its tombstone remains: a batch at
    /// or below the last it sent may have been written and cannot be told
    /// apart from a new one. A caller that cannot read the refusal may treat
    /// it as [`Self::Unknown`].
    Retired,
}

/// Why saved or received producer state is refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StateRefused {
    /// The bytes are not what this build writes.
    Unreadable,
    /// The state holds a batch cut by a leader change, written in part as
    /// pieces by a build before batch entries. This build cannot answer its
    /// re-send, so it does not guess; see `docs/raft-batch-entries-design.md`,
    /// "Logs that hold pieces".
    HoldsCut,
}

impl fmt::Display for StateRefused {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Unreadable => write!(f, "it does not parse"),
            Self::HoldsCut => write!(
                f,
                "it holds a batch cut by a leader change, written as pieces by a build before batch entries; this build cannot read it, so the copy or cluster must start again on empty directories"
            ),
        }
    }
}

/// The producers a log refuses by name, as one copy of a shard hands them to
/// another that starts at a later base: the newest batch of each producer a
/// purge forgot completely ([`Tombstone`]). Nothing in the records says they
/// were written, so a copy that starts past them knows them only this way.
/// See `docs/per-shard-raft.md`, "Idempotent publishes".
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ForgottenProducers {
    pub(super) tombstones: HashMap<u64, Tombstone>,
}

impl ForgottenProducers {
    /// Tombstones naming each `(producer, sequence)`.
    #[cfg(test)]
    pub(crate) fn of(retired: impl IntoIterator<Item = (u64, u64)>) -> Self {
        let tombstone = |sequence| Tombstone { sequence, last: 0 };
        Self {
            tombstones: retired
                .into_iter()
                .map(|(id, sequence)| (id, tombstone(sequence)))
                .collect(),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.tombstones.is_empty()
    }

    /// The batch refused for `producer_id`: that sequence and older ones.
    pub fn sequence(&self, producer_id: u64) -> Option<u64> {
        self.tombstones.get(&producer_id).map(|t| t.sequence)
    }

    /// The `producers.forgotten` file's first table, always empty, with the
    /// tombstones after it when there are any.
    pub fn encode(&self) -> Vec<u8> {
        let mut out = encode_forgotten(&HashMap::default());
        if self.tombstones.is_empty() {
            return out;
        }
        let mut body = out.split_off(8);
        encode_tombstones(&mut body, &self.tombstones);
        out.truncate(4);
        out.extend_from_slice(&crate::segment::format::crc32(&[&body]).to_be_bytes());
        out.extend_from_slice(&body);
        out
    }

    /// What [`Self::encode`] wrote. A first table that is not empty holds
    /// cut batches, and is refused.
    pub fn decode(bytes: &[u8]) -> Result<Self, StateRefused> {
        let mut reader = Reader(bytes);
        if reader.u32().ok_or(StateRefused::Unreadable)? != FORGOTTEN_MAGIC {
            return Err(StateRefused::Unreadable);
        }
        let crc = reader.u32().ok_or(StateRefused::Unreadable)?;
        if crate::segment::format::crc32(&[reader.0]) != crc {
            return Err(StateRefused::Unreadable);
        }
        reader.no_cuts()?;
        let tombstones = if reader.0.is_empty() {
            HashMap::default()
        } else {
            // `encode` leaves an empty table out, so one state has one
            // encoding.
            Some(reader.tombstones().ok_or(StateRefused::Unreadable)?)
                .filter(|t| !t.is_empty())
                .ok_or(StateRefused::Unreadable)?
        };
        if !reader.0.is_empty() {
            return Err(StateRefused::Unreadable);
        }
        Ok(Self { tombstones })
    }
}

/// A producer a purge forgot completely: every batch of it was below the
/// new base. Its re-send of `sequence` or anything older is refused as
/// expired, where the log alone would take a re-send at sequence 0 as new.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Tombstone {
    pub(super) sequence: u64,
    /// The offset of the producer's last record, so the oldest goes first
    /// past [`MAX_PRODUCERS`].
    pub(super) last: Offset,
}

/// Every producer a shard's log holds batches for.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct ProducerState {
    producers: HashMap<u64, Producer>,
    /// The newest batch, while records of it are still to come. Only a
    /// record log has one between appends: a Raft log's batch is one entry.
    open: Option<OpenBatch>,
    /// Producers a purge forgot completely, at most [`MAX_PRODUCERS`].
    /// Committed records below the base account for them, so every copy
    /// derives the same and a snapshot hands them on.
    tombstones: HashMap<u64, Tombstone>,
    /// Every id in `producers` or `tombstones`, so `highest_known` finds the
    /// top of a range without walking both tables on each Kafka batch.
    /// Derived: not in the snapshot, and equal whenever the tables are.
    known: BTreeSet<u64>,
    /// The base of the snapshot whose tombstones were taken in last, until
    /// the reset to it. Saved in `producers.forgotten`. Not in the snapshot.
    installed: Option<Offset>,
    /// Whether this is a Raft log, whose reset forgets the producers below
    /// the new base as a purge does. Not part of the snapshot.
    raft: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct Producer {
    /// Sequence of the newest batch held.
    last_sequence: u64,
    /// The newest batches, newest last; the last entry is `last_sequence`,
    /// and the ones before it count down by one.
    recent: VecDeque<HeldBatch>,
}

impl Producer {
    fn last_offset(&self) -> Offset {
        self.recent.back().map(|batch| batch.last).unwrap_or(0)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct HeldBatch {
    first: Offset,
    last: Offset,
    digest: Option<PayloadDigest>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct OpenBatch {
    batch: ProducerBatch,
    first: Offset,
    /// The position its next record has.
    held: u32,
    /// One past the last record held of it.
    next: Offset,
    /// Of the `held` records so far.
    digest: Option<PayloadDigest>,
}

impl OpenBatch {
    fn is(&self, producer_id: u64, sequence: u64) -> bool {
        self.batch.producer_id == producer_id && self.batch.sequence == sequence
    }
}

impl ProducerState {
    #[cfg(test)]
    pub(crate) fn of_raft_log() -> Self {
        Self {
            raft: true,
            ..Self::default()
        }
    }

    /// The highest id in `ids` this log holds batches or a tombstone for.
    pub(crate) fn highest_known(&self, ids: RangeInclusive<u64>) -> Option<u64> {
        self.known.range(ids).next_back().copied()
    }

    /// Bring `known` in step for `id` after either table changed.
    fn refresh_known(&mut self, id: u64) {
        if self.producers.contains_key(&id) || self.tombstones.contains_key(&id) {
            self.known.insert(id);
        } else {
            self.known.remove(&id);
        }
    }

    /// Rebuild `known` after a change that touched many ids at once.
    fn rebuild_known(&mut self) {
        self.known = self
            .producers
            .keys()
            .chain(self.tombstones.keys())
            .copied()
            .collect();
    }

    /// Where `sequence` stands for `producer_id`.
    pub(crate) fn classify(&self, producer_id: u64, sequence: u64) -> ProducerSequence {
        if let Some(open) = &self.open
            && open.is(producer_id, sequence)
        {
            return ProducerSequence::Partial {
                first: open.first,
                held: open.held,
                len: open.batch.len,
                digest: open.digest,
            };
        }
        let Some(producer) = self.producers.get(&producer_id) else {
            return match self.tombstones.get(&producer_id) {
                Some(tombstone) if sequence <= tombstone.sequence => ProducerSequence::Retired,
                _ => ProducerSequence::Unknown,
            };
        };
        let expected = producer.last_sequence + 1;
        if sequence == expected {
            return ProducerSequence::Next;
        }
        if sequence > expected {
            return ProducerSequence::Gap { expected };
        }
        let back = (producer.last_sequence - sequence) as usize;
        match producer.recent.len().checked_sub(back + 1) {
            Some(index) => {
                let batch = producer.recent[index];
                ProducerSequence::Held {
                    first: batch.first,
                    last: batch.last,
                    digest: batch.digest,
                }
            }
            None => ProducerSequence::Expired,
        }
    }

    /// The sequence `producer_id` owes next, or `None` for a producer the log
    /// holds no batch from.
    pub(crate) fn next_sequence(&self, producer_id: u64) -> Option<u64> {
        self.producers
            .get(&producer_id)
            .map(|producer| producer.last_sequence + 1)
    }

    /// The count a 31-bit sequence from `producer_id` should be lifted
    /// toward: what it owes next, or one past its tombstone. A forgotten
    /// producer's tombstone is 64-bit, so lifting against nothing would read
    /// a wrapped sequence as old.
    pub(crate) fn lift_basis(&self, producer_id: u64) -> Option<u64> {
        self.next_sequence(producer_id).or_else(|| {
            self.tombstones
                .get(&producer_id)
                .map(|tombstone| tombstone.sequence + 1)
        })
    }

    /// Whether a batch is waiting for more of its records. While one is, an
    /// unmarked append has to be observed too, since it ends the batch.
    pub(crate) fn is_open(&self) -> bool {
        self.open.is_some()
    }

    /// Account for the record at `offset`, whose payload's
    /// [`marked_digest`] is `record`. Records are observed in offset order; an
    /// unmarked one only matters while a batch is open, and may be skipped
    /// otherwise.
    pub(crate) fn observe(&mut self, offset: Offset, mark: RecordMark, record: u64) {
        match mark {
            RecordMark::Continues => {
                if let Some(open) = &mut self.open
                    && open.next == offset
                {
                    open.held += 1;
                    open.next = offset + 1;
                    open.digest = open.digest.map(|digest| digest.then(record));
                    if open.held >= open.batch.len {
                        let open = self.open.take().expect("open batch");
                        self.complete(open, offset);
                    }
                } else {
                    // Its opening record is not here (trimmed, or before the
                    // base a replica was rebuilt at), so the batch is unusable.
                    self.open = None;
                }
            }
            RecordMark::Opens(batch) => {
                // Whatever wrote a batch still open stopped, and the records
                // after it belong to someone else. It is written again whole.
                let open = OpenBatch {
                    batch,
                    first: offset,
                    held: 1,
                    next: offset + 1,
                    digest: Some(PayloadDigest::EMPTY.then(record)),
                };
                if batch.len <= 1 {
                    self.open = None;
                    self.complete(open, offset);
                } else {
                    self.open = Some(open);
                }
            }
            RecordMark::None
            | RecordMark::GenerationStart
            | RecordMark::Commit
            | RecordMark::Trim { .. }
            | RecordMark::Membership
            | RecordMark::CounterDelta
            | RecordMark::CounterCheckpoint
            | RecordMark::Group
            | RecordMark::OffsetRule => self.open = None,
            // A frame log observes a batch entry record by record
            // (`frames::FrameProducers::observe`); whole, it opens nothing.
            RecordMark::Batch(_) => self.open = None,
        }
    }

    /// Drop an open batch the log has moved past without finishing: the next
    /// record is at `tail` and did not continue it.
    pub(crate) fn settle(&mut self, tail: Offset) {
        if self.open.as_ref().is_some_and(|open| open.next < tail) {
            self.open = None;
        }
    }

    /// Forget batches retention removed, and producers left with none.
    pub(crate) fn prune(&mut self, base: Offset) {
        if self.open.is_some_and(|open| open.first < base) {
            self.open = None;
        }
        let tombstones = &mut self.tombstones;
        self.producers.retain(|id, producer| {
            let newest = Tombstone {
                sequence: producer.last_sequence,
                last: producer.last_offset(),
            };
            while producer
                .recent
                .front()
                .is_some_and(|batch| batch.first < base)
            {
                producer.recent.pop_front();
            }
            // Without this a re-send at sequence 0 would read as a new
            // producer and be written again.
            if producer.recent.is_empty() {
                bury(tombstones, *id, newest);
            }
            !producer.recent.is_empty()
        });
        bound_tombstones(&mut self.tombstones);
        self.rebuild_known();
    }

    /// Forget the producers below `base`, ahead of a reset that drops the
    /// log and starts it again at `base`.
    ///
    /// A Raft log resets at or past its tail. With no snapshot installed at
    /// `base`, every record it held was applied, so committed, and its
    /// producers are buried like a purge's. After an install the records
    /// below `base` may be ones the leader never had, so nothing they say is
    /// kept: the snapshot carried what the committed ones do. The install
    /// stays noted until [`Self::reset_done`], so a reset redone after a
    /// crash still knows it follows one.
    pub(crate) fn forget_before(&mut self, base: Offset) {
        if !self.raft {
            return;
        }
        // The one read of `installed`. A reset refused or failed, or a purge
        // that trims instead, leaves it set. That is harmless: it counts only
        // for a reset to that same base, and the next install overwrites it.
        if self.installed != Some(base) {
            for (id, producer) in &self.producers {
                if producer.last_offset() < base {
                    let newest = Tombstone {
                        sequence: producer.last_sequence,
                        last: producer.last_offset(),
                    };
                    bury(&mut self.tombstones, *id, newest);
                }
            }
            bound_tombstones(&mut self.tombstones);
            self.rebuild_known();
        }
        self.open = None;
    }

    /// The reset after [`Self::forget_before`] has dropped the records.
    pub(crate) fn reset_done(&mut self) {
        self.installed = None;
    }

    /// The base of an installed snapshot whose reset has not dropped the
    /// records yet.
    #[cfg(feature = "raft")]
    pub(crate) fn installed(&self) -> Option<Offset> {
        self.installed
    }

    /// What a snapshot at the log's base hands on.
    pub(crate) fn carried(&self) -> ForgottenProducers {
        ForgottenProducers {
            tombstones: self.tombstones.clone(),
        }
    }

    #[cfg(test)]
    pub(crate) fn tombstones(&self) -> &HashMap<u64, Tombstone> {
        &self.tombstones
    }

    /// Take in the producers a snapshot at `base` carries, ahead of the
    /// reset to `base`.
    pub(super) fn install(&mut self, base: Offset, carried: ForgottenProducers) {
        for (id, tombstone) in carried.tombstones {
            bury(&mut self.tombstones, id, tombstone);
        }
        bound_tombstones(&mut self.tombstones);
        self.rebuild_known();
        self.installed = Some(base);
    }

    /// What `producers.forgotten` holds for this table.
    pub(super) fn saved(&self) -> SavedForgotten {
        SavedForgotten {
            installed: self.installed,
            tombstones: self.tombstones.clone(),
        }
    }

    fn restore(&mut self, saved: SavedForgotten) {
        for (id, tombstone) in saved.tombstones {
            bury(&mut self.tombstones, id, tombstone);
        }
        bound_tombstones(&mut self.tombstones);
        self.rebuild_known();
        self.installed = saved.installed;
    }

    /// `last` is the offset of the batch's last record.
    fn complete(&mut self, open: OpenBatch, last: Offset) {
        let OpenBatch {
            batch,
            first,
            digest,
            ..
        } = open;
        let producer = self
            .producers
            .entry(batch.producer_id)
            .or_insert_with(|| Producer {
                last_sequence: batch.sequence,
                recent: VecDeque::new(),
            });
        // The window has to be consecutive sequences. Anything else -- the
        // first batch seen, or one after a history this log never held --
        // starts it again.
        if producer.recent.is_empty() || batch.sequence != producer.last_sequence + 1 {
            producer.recent.clear();
        }
        producer.last_sequence = batch.sequence;
        if producer.recent.len() == WINDOW {
            producer.recent.pop_front();
        }
        producer.recent.push_back(HeldBatch {
            first,
            last,
            digest,
        });
        if self.producers.len() > MAX_PRODUCERS
            && let Some(coldest) = self
                .producers
                .iter()
                .min_by_key(|(_, producer)| producer.last_offset())
                .map(|(id, _)| *id)
        {
            self.producers.remove(&coldest);
            self.refresh_known(coldest);
        }
        self.refresh_known(batch.producer_id);
    }

    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.producers.len()
    }
}

/// Remember `tombstone` for `id`. The newer one wins.
fn bury(tombstones: &mut HashMap<u64, Tombstone>, id: u64, tombstone: Tombstone) {
    let kept = tombstones.entry(id).or_insert(tombstone);
    kept.sequence = kept.sequence.max(tombstone.sequence);
    kept.last = kept.last.max(tombstone.last);
}

/// Keep the newest [`MAX_PRODUCERS`] tombstones. Ties go by producer, so
/// every copy keeps the same ones.
fn bound_tombstones(tombstones: &mut HashMap<u64, Tombstone>) {
    let excess = tombstones.len().saturating_sub(MAX_PRODUCERS);
    if excess == 0 {
        return;
    }
    let mut oldest: Vec<_> = tombstones.iter().map(|(id, t)| (t.last, *id)).collect();
    oldest.select_nth_unstable(excess - 1);
    for (_, id) in &oldest[..excess] {
        tombstones.remove(id);
    }
}

// The snapshot file.
//
// magic "FLPS" u32, version u16, reserved u16, as_of u64, producers u32,
// crc32 u32 over everything after the header, then:
//   open batch: present u8, and when 1 a batch in progress
//   cut batches: count u32, always 0
//   forgotten cuts: count u32, always 0
//   evicted cuts: count u32, always 0
//   carried cuts: count u32, always 0
//   per producer: id u64, last_sequence u64, batches u16,
//                 then per batch: first u64, last u64, pieces u32 (always 0),
//                 digest
// A batch in progress is producer_id u64, sequence u64, len u32,
// has_first u8 (always 1), first u64, held u32, next u64, pieces u8
// (always 0), digest. A digest is present u8 then value u64 (zero when
// absent).
//
// Only this version is read. An older one is ignored, like a damaged file,
// and the state is rebuilt from the log. One that holds a cut batch is
// refused.

const SNAPSHOT_MAGIC: u32 = 0x464C_5053;
const SNAPSHOT_VERSION: u16 = 5;
pub(super) const SNAPSHOT_HEADER_LEN: usize = 24;

pub(crate) fn snapshot_file_name() -> &'static str {
    "producers"
}

fn path_in(dir: &Path) -> PathBuf {
    dir.join(snapshot_file_name())
}

pub(super) fn encode(state: &ProducerState, as_of: Offset) -> Vec<u8> {
    let mut body = Vec::new();
    match &state.open {
        None => body.push(0),
        Some(open) => {
            body.push(1);
            encode_open(&mut body, open);
        }
    }
    // The cut, forgotten, evicted and carried tables.
    for _ in 0..4 {
        body.extend_from_slice(&0u32.to_be_bytes());
    }
    for (id, producer) in &state.producers {
        body.extend_from_slice(&id.to_be_bytes());
        body.extend_from_slice(&producer.last_sequence.to_be_bytes());
        body.extend_from_slice(&(producer.recent.len() as u16).to_be_bytes());
        for batch in &producer.recent {
            body.extend_from_slice(&batch.first.to_be_bytes());
            body.extend_from_slice(&batch.last.to_be_bytes());
            body.extend_from_slice(&0u32.to_be_bytes());
            encode_digest(&mut body, batch.digest);
        }
    }
    let mut out = Vec::with_capacity(SNAPSHOT_HEADER_LEN + body.len());
    out.extend_from_slice(&SNAPSHOT_MAGIC.to_be_bytes());
    out.extend_from_slice(&SNAPSHOT_VERSION.to_be_bytes());
    out.extend_from_slice(&0u16.to_be_bytes());
    out.extend_from_slice(&as_of.to_be_bytes());
    out.extend_from_slice(&(state.producers.len() as u32).to_be_bytes());
    out.extend_from_slice(&crate::segment::format::crc32(&[&body]).to_be_bytes());
    out.extend_from_slice(&body);
    out
}

fn encode_open(body: &mut Vec<u8>, open: &OpenBatch) {
    body.extend_from_slice(&open.batch.producer_id.to_be_bytes());
    body.extend_from_slice(&open.batch.sequence.to_be_bytes());
    body.extend_from_slice(&open.batch.len.to_be_bytes());
    body.push(1);
    body.extend_from_slice(&open.first.to_be_bytes());
    body.extend_from_slice(&open.held.to_be_bytes());
    body.extend_from_slice(&open.next.to_be_bytes());
    body.push(0);
    encode_digest(body, open.digest);
}

fn encode_digest(body: &mut Vec<u8>, digest: Option<PayloadDigest>) {
    body.push(u8::from(digest.is_some()));
    body.extend_from_slice(&digest.map_or(0, PayloadDigest::to_bits).to_be_bytes());
}

/// The state a snapshot holds and the offset it is as of.
/// [`StateRefused::Unreadable`] when `bytes` are not a snapshot at
/// [`SNAPSHOT_VERSION`].
pub(super) fn decode(bytes: &[u8]) -> Result<(ProducerState, Offset), StateRefused> {
    use StateRefused::Unreadable;

    let mut reader = Reader(bytes);
    if reader.u32().ok_or(Unreadable)? != SNAPSHOT_MAGIC {
        return Err(Unreadable);
    }
    if reader.u16().ok_or(Unreadable)? != SNAPSHOT_VERSION {
        return Err(Unreadable);
    }
    reader.u16().ok_or(Unreadable)?;
    let as_of = reader.u64().ok_or(Unreadable)?;
    let count = reader.u32().ok_or(Unreadable)? as usize;
    let crc = reader.u32().ok_or(Unreadable)?;
    if crate::segment::format::crc32(&[reader.0]) != crc {
        return Err(Unreadable);
    }
    let open = match reader.u8().ok_or(Unreadable)? {
        0 => None,
        1 => Some(reader.open()?),
        _ => return Err(Unreadable),
    };
    // The cut, forgotten, evicted and carried tables.
    for _ in 0..4 {
        reader.no_cuts()?;
    }
    let mut producers =
        HashMap::with_capacity_and_hasher(count.min(MAX_PRODUCERS), Default::default());
    for _ in 0..count {
        let id = reader.u64().ok_or(Unreadable)?;
        let last_sequence = reader.u64().ok_or(Unreadable)?;
        let batches = reader.u16().ok_or(Unreadable)? as usize;
        let mut recent = VecDeque::with_capacity(batches.min(WINDOW));
        for _ in 0..batches {
            let first = reader.u64().ok_or(Unreadable)?;
            let last = reader.u64().ok_or(Unreadable)?;
            // Builds before batch entries wrote pieces for any batch written as
            // pieces, cut or not; this build cannot read those.
            if reader.u32().ok_or(Unreadable)? != 0 {
                return Err(StateRefused::HoldsCut);
            }
            recent.push_back(HeldBatch {
                first,
                last,
                digest: reader.digest().ok_or(Unreadable)?,
            });
        }
        producers.insert(
            id,
            Producer {
                last_sequence,
                recent,
            },
        );
    }
    if !reader.0.is_empty() {
        return Err(Unreadable);
    }
    Ok((
        ProducerState {
            known: producers.keys().copied().collect(),
            producers,
            open,
            tombstones: HashMap::default(),
            installed: None,
            raft: false,
        },
        as_of,
    ))
}

struct Reader<'a>(&'a [u8]);

impl Reader<'_> {
    fn take<const N: usize>(&mut self) -> Option<[u8; N]> {
        let (head, rest) = self.0.split_first_chunk::<N>()?;
        self.0 = rest;
        Some(*head)
    }
    /// A table of cut batches, which this build writes empty.
    fn no_cuts(&mut self) -> Result<(), StateRefused> {
        match self.u32() {
            Some(0) => Ok(()),
            Some(_) => Err(StateRefused::HoldsCut),
            None => Err(StateRefused::Unreadable),
        }
    }
    fn tombstones(&mut self) -> Option<HashMap<u64, Tombstone>> {
        let mut tombstones = HashMap::default();
        for _ in 0..self.u32()? {
            let id = self.u64()?;
            let sequence = self.u64()?;
            let last = self.u64()?;
            tombstones.insert(id, Tombstone { sequence, last });
        }
        Some(tombstones)
    }

    fn u8(&mut self) -> Option<u8> {
        self.take::<1>().map(|b| b[0])
    }
    fn u16(&mut self) -> Option<u16> {
        self.take().map(u16::from_be_bytes)
    }
    fn u32(&mut self) -> Option<u32> {
        self.take().map(u32::from_be_bytes)
    }
    fn u64(&mut self) -> Option<u64> {
        self.take().map(u64::from_be_bytes)
    }
    /// A batch in progress. One without its first record, or continued by
    /// a piece, was cut.
    fn open(&mut self) -> Result<OpenBatch, StateRefused> {
        use StateRefused::{HoldsCut, Unreadable};

        let batch = ProducerBatch {
            producer_id: self.u64().ok_or(Unreadable)?,
            sequence: self.u64().ok_or(Unreadable)?,
            len: self.u32().ok_or(Unreadable)?,
        };
        let has_first = self.u8().ok_or(Unreadable)?;
        let first = self.u64().ok_or(Unreadable)?;
        let held = self.u32().ok_or(Unreadable)?;
        let next = self.u64().ok_or(Unreadable)?;
        let pieces = self.u8().ok_or(Unreadable)?;
        let digest = self.digest().ok_or(Unreadable)?;
        match (has_first, pieces) {
            (1, 0) => Ok(OpenBatch {
                batch,
                first,
                held,
                next,
                digest,
            }),
            (0 | 1, 0 | 1) => Err(HoldsCut),
            _ => Err(Unreadable),
        }
    }

    /// A batch's digest, `Some(None)` when the snapshot has none for it.
    fn digest(&mut self) -> Option<Option<PayloadDigest>> {
        let present = self.u8()?;
        let bits = self.u64()?;
        match present {
            0 => Some(None),
            1 => Some(Some(PayloadDigest::from_bits(bits))),
            _ => None,
        }
    }
}

/// Rebuild producer state for the log `segments` holds.
///
/// Starts from the snapshot when it describes a prefix of this log, and from
/// the oldest record otherwise, then replays the marks up to the tail. On open
/// the active segment's marks come from recovery's scan (`active_marks`), so
/// with a current snapshot nothing is read that recovery did not already read.
/// `raft` is whether this is a Raft log. Also returns what the forgotten
/// file holds, so a purge that changes nothing need not read it again.
pub(super) fn rebuild(
    dir: &Path,
    segments: &SegmentSet,
    active_marks: Option<&[(Offset, RecordMark, u64)]>,
    raft: bool,
) -> crate::Result<(ProducerState, SavedForgotten)> {
    let base = segments.base_offset();
    let tail = segments.tail_offset();
    let keys = segments.keyring();
    let (mut state, from) = match load(dir, keys.as_deref())? {
        Some((state, as_of)) if base <= as_of && as_of <= tail => (state, as_of),
        _ => (ProducerState::default(), base),
    };
    state.raft = raft;
    // Not in the records and maybe not in the snapshot: see
    // `store_forgotten`.
    let saved = load_forgotten(dir, keys.as_deref())?;
    state.restore(saved.clone());
    state.prune(base);

    let active_base = segments.active().base_offset();
    let read_to = match active_marks {
        Some(_) => active_base,
        None => tail,
    };
    let mut next = from;
    while next < read_to {
        let records = segments.read(
            next,
            // A trim ends a batch, so the rebuild sees it.
            ReadBudget::new(REBUILD_READ_BYTES, usize::MAX).with_trims(TrimRecords::Include),
        )?;
        let Some(last) = records.last() else { break };
        let after = last.offset + 1;
        for record in records
            .into_iter()
            .take_while(|record| record.offset < read_to)
        {
            let digest = marked_digest(record.mark, &record.payload);
            state.observe(record.offset, record.mark, digest);
        }
        next = after;
    }
    if let Some(marks) = active_marks {
        for (offset, mark, digest) in marks.iter().filter(|(offset, ..)| *offset >= from) {
            state.observe(*offset, *mark, *digest);
        }
    }
    state.settle(tail);
    if from < active_base {
        metrics::counter!(metrics_names::PRODUCER_STATE_REBUILT_TOTAL).increment(1);
    }
    Ok((state, saved))
}

/// A record's contribution to its batch's [`PayloadDigest`]: the payload's
/// digest for a marked record, and zero for an unmarked one, which belongs to
/// no batch.
pub(crate) fn marked_digest(mark: RecordMark, payload: &[u8]) -> u64 {
    match mark {
        RecordMark::None
        | RecordMark::GenerationStart
        | RecordMark::Commit
        | RecordMark::Trim { .. }
        | RecordMark::Membership
        | RecordMark::CounterDelta
        | RecordMark::CounterCheckpoint
        | RecordMark::Group
        | RecordMark::OffsetRule
        | RecordMark::Batch(_) => 0,
        RecordMark::Opens(_) | RecordMark::Continues => crate::log::record_digest(payload),
    }
}

/// How much one read of a rebuild may hold in memory.
pub(super) const REBUILD_READ_BYTES: usize = 1024 * 1024;

/// The saved state and the offset it is as of, or `None` when there is no
/// usable snapshot. Unreadable, or of another version, is the same as absent:
/// the log has the answer. A snapshot that holds a cut batch is an error:
/// the log that wrote it may hold pieces this build cannot read.
pub(super) fn load(
    dir: &Path,
    keys: Option<&OpenKeyring>,
) -> crate::Result<Option<(ProducerState, Offset)>> {
    let path = path_in(dir);
    let Ok(bytes) = crate::fs::read(&path) else {
        return Ok(None);
    };
    // Derived from the log, so a snapshot that does not open is rebuilt like
    // one that does not decode.
    let bytes = match open_whole_file(keys, snapshot_file_name(), bytes) {
        Ok(bytes) => bytes,
        Err(err) => {
            tracing::warn!(
                file = %path.display(),
                error = %err,
                "the producer snapshot does not open; rebuilding producer state from the log",
            );
            return Ok(None);
        }
    };
    match decode(&bytes) {
        Ok(decoded) => Ok(Some(decoded)),
        Err(StateRefused::HoldsCut) => Err(refused(&path, StateRefused::HoldsCut)),
        Err(StateRefused::Unreadable) => {
            let version = bytes
                .get(4..6)
                .map(|raw| u16::from_be_bytes([raw[0], raw[1]]));
            tracing::warn!(
                file = %path.display(),
                ?version,
                expected = SNAPSHOT_VERSION,
                "the producer snapshot is unreadable or of another version; rebuilding producer state from the log",
            );
            Ok(None)
        }
    }
}

fn refused(path: &Path, why: StateRefused) -> crate::StorageError {
    crate::StorageError::Io(std::io::Error::new(
        std::io::ErrorKind::InvalidData,
        format!("{} is refused: {why}", path.display()),
    ))
}

/// Save `state` as of `as_of`, through a temporary and a rename so a reader
/// never sees half a file.
///
/// Not flushed. A snapshot lost to a crash is rebuilt from the log on the
/// next open, the same bargain the sparse index makes.
pub(super) fn store(
    dir: &Path,
    keys: Option<&OpenKeyring>,
    state: &ProducerState,
    as_of: Offset,
) -> std::io::Result<()> {
    let path = path_in(dir);
    let temporary = path.with_extension("tmp");
    let bytes = seal_whole_file(keys, snapshot_file_name(), encode(state, as_of))?;
    crate::fs::write(&temporary, bytes)?;
    crate::fs::rename(&temporary, &path)
}

/// Remove the snapshot, when the records it describes are no longer the log's.
pub(super) fn discard(dir: &Path) -> std::io::Result<()> {
    match crate::fs::remove_file(path_in(dir)) {
        Err(err) if err.kind() != std::io::ErrorKind::NotFound => Err(err),
        _ => Ok(()),
    }
}

const FORGOTTEN_MAGIC: u32 = 0x464C_5046;

pub(crate) fn forgotten_file_name() -> &'static str {
    "producers.forgotten"
}

pub(super) fn forgotten_temporary_name() -> &'static str {
    "producers.forgotten.tmp"
}

/// What `producers.forgotten` holds: [`ProducerState::saved`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct SavedForgotten {
    installed: Option<Offset>,
    tombstones: HashMap<u64, Tombstone>,
}

// The file is two tables of cut batches in the layout below, both always
// empty, then the installed base u64 (u64::MAX for none), then the
// tombstones when there are any: count u32, then per producer producer_id
// u64, sequence u64, last u64. The crc covers all of it. A file with the
// first table alone predates the second, and holds no more.
fn encode_saved(saved: &SavedForgotten) -> Vec<u8> {
    let mut out = encode_forgotten(&HashMap::default());
    let mut body = out.split_off(8);
    body.extend_from_slice(&0u32.to_be_bytes());
    body.extend_from_slice(&saved.installed.unwrap_or(u64::MAX).to_be_bytes());
    if !saved.tombstones.is_empty() {
        encode_tombstones(&mut body, &saved.tombstones);
    }
    out.truncate(4);
    out.extend_from_slice(&crate::segment::format::crc32(&[&body]).to_be_bytes());
    out.extend_from_slice(&body);
    out
}

fn decode_saved(bytes: &[u8]) -> Result<SavedForgotten, StateRefused> {
    use StateRefused::Unreadable;

    let mut reader = Reader(bytes);
    if reader.u32().ok_or(Unreadable)? != FORGOTTEN_MAGIC {
        return Err(Unreadable);
    }
    let crc = reader.u32().ok_or(Unreadable)?;
    if crate::segment::format::crc32(&[reader.0]) != crc {
        return Err(Unreadable);
    }
    reader.no_cuts()?;
    let mut saved = SavedForgotten::default();
    if !reader.0.is_empty() {
        reader.no_cuts()?;
        saved.installed = Some(reader.u64().ok_or(Unreadable)?).filter(|base| *base != u64::MAX);
        if !reader.0.is_empty() {
            saved.tombstones = Some(reader.tombstones().ok_or(Unreadable)?)
                .filter(|t| !t.is_empty())
                .ok_or(Unreadable)?;
        }
    }
    if !reader.0.is_empty() {
        return Err(Unreadable);
    }
    Ok(saved)
}

// Layout: magic u32, crc32 of the rest u32, count u32, then per batch
// producer_id u64, sequence u64.
fn encode_forgotten(forgotten: &HashMap<u64, u64>) -> Vec<u8> {
    let mut body = Vec::with_capacity(4 + forgotten.len() * 16);
    body.extend_from_slice(&(forgotten.len() as u32).to_be_bytes());
    // Sorted, so one table always encodes to the same bytes.
    let mut sorted: Vec<_> = forgotten.iter().collect();
    sorted.sort_unstable();
    for (id, sequence) in sorted {
        body.extend_from_slice(&id.to_be_bytes());
        body.extend_from_slice(&sequence.to_be_bytes());
    }
    let mut out = Vec::with_capacity(8 + body.len());
    out.extend_from_slice(&FORGOTTEN_MAGIC.to_be_bytes());
    out.extend_from_slice(&crate::segment::format::crc32(&[&body]).to_be_bytes());
    out.extend_from_slice(&body);
    out
}

fn encode_tombstones(body: &mut Vec<u8>, tombstones: &HashMap<u64, Tombstone>) {
    body.extend_from_slice(&(tombstones.len() as u32).to_be_bytes());
    let mut sorted: Vec<_> = tombstones.iter().collect();
    sorted.sort_unstable_by_key(|(id, _)| **id);
    for (id, tombstone) in sorted {
        body.extend_from_slice(&id.to_be_bytes());
        body.extend_from_slice(&tombstone.sequence.to_be_bytes());
        body.extend_from_slice(&tombstone.last.to_be_bytes());
    }
}

/// Builds what a log that starts at `base` has to refuse by name, from a
/// log's carried producers and its records from its base up to `base`, fed
/// in order. Nothing else this copy keeps goes in: not the live table, whose
/// records past `base` may be cut back.
pub(crate) struct CarriedFrom {
    state: ProducerState,
}

impl CarriedFrom {
    pub(super) fn new(carried: ForgottenProducers) -> Self {
        let mut state = ProducerState {
            raft: true,
            tombstones: carried.tombstones,
            ..ProducerState::default()
        };
        state.rebuild_known();
        Self { state }
    }

    pub(crate) fn observe(&mut self, offset: Offset, mark: RecordMark, payload: &[u8]) {
        self.state
            .observe(offset, mark, marked_digest(mark, payload));
    }

    pub(crate) fn finish(mut self, base: Offset) -> ForgottenProducers {
        self.state.prune(base);
        self.state.carried()
    }
}

/// Whether the forgotten producers saved in `dir` are sealed.
#[cfg(feature = "raft")]
pub(super) fn forgotten_sealed_in(dir: &Path) -> std::io::Result<bool> {
    Ok(crate::state_file::load(dir, forgotten_file_name())?
        .is_some_and(|bytes| crate::encryption::FileSeal::is_sealed(&bytes)))
}

/// The forgotten producers saved by [`store_forgotten`]; none when the file
/// is absent. Unreadable is an error: the log does not have the answer, and
/// opening without it could take a re-send as new. So is a file that holds
/// a cut batch.
///
/// A sealed file opens under `keys`; one that does not is damage, for the
/// same reason.
pub(super) fn load_forgotten(
    dir: &Path,
    keys: Option<&OpenKeyring>,
) -> crate::Result<SavedForgotten> {
    let path = dir.join(forgotten_file_name());
    let bytes = match crate::fs::read(&path) {
        Ok(bytes) => bytes,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
            return Ok(SavedForgotten::default());
        }
        Err(err) => return Err(crate::StorageError::Io(err)),
    };
    let bytes = open_whole_file(keys, forgotten_file_name(), bytes)
        .map_err(|err| err.in_shard(dir.display()))?;
    decode_saved(&bytes).map_err(|why| refused(&path, why))
}

/// Save the forgotten producers, flushed. A producer forgotten because its
/// records were purged cannot be read back from the log, and the snapshot is
/// not flushed and is discarded by a truncation, so this file is written
/// before the records go.
pub(super) fn store_forgotten(
    dir: &Path,
    keys: Option<&OpenKeyring>,
    saved: &SavedForgotten,
) -> crate::Result<()> {
    use std::io::Write;

    let path = dir.join(forgotten_file_name());
    let bytes = seal_whole_file(keys, forgotten_file_name(), encode_saved(saved))
        .map_err(crate::StorageError::Io)?;
    // Not `with_extension`, which would name the snapshot's temporary.
    let temporary = dir.join(forgotten_temporary_name());
    {
        let mut file = crate::fs::File::create(&temporary).map_err(crate::StorageError::Io)?;
        file.write_all(&bytes).map_err(crate::StorageError::Io)?;
        crate::io::sync_all(&file)?;
    }
    crate::fs::rename(&temporary, &path).map_err(crate::StorageError::Io)?;
    crate::io::sync_dir(dir)?;
    Ok(())
}

#[cfg(feature = "raft")]
pub(crate) mod frames;
#[cfg(test)]
mod tests;
