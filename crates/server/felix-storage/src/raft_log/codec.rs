//! Entries as records and back.

use std::io;
use std::ops::Deref;

use bytes::Bytes;
use openraft::RaftTypeConfig;
use openraft::entry::{Entry, EntryPayload, RaftEntry};
use openraft::type_config::alias::CommittedLeaderIdOf;

use super::{LogTypes, WrittenToken, generation_of, invalid, log_id, term_of};
use crate::log::Index;
use crate::log::{AppendRecord, CondPiece, LogRecord, Offset, RecordMark};

/// How one user of the log stores what only it understands: its commands,
/// its membership and its node ids.
///
/// Storage keeps the bytes as given. A decode that fails stops the read.
pub trait EntryCodec<C: RaftTypeConfig>: Send + Sync + 'static {
    /// A command as the record that holds it. The record's mark must not be
    /// [`RecordMark::GenerationStart`] or [`RecordMark::Membership`], which
    /// are how a blank and a membership entry are stored, nor a trim: a
    /// trim sets a floor the log deletes below on its own, and only a purge
    /// may delete entries.
    fn encode_data(&self, data: &C::D) -> io::Result<AppendRecord>;

    /// The command a record holds. Given every record that is not a blank or
    /// a membership entry. Its `checksum` is 0 when the record comes from
    /// memory and not from a segment, so a command must not depend on it.
    fn decode_data(&self, record: LogRecord) -> io::Result<C::D>;

    /// Whether `data`, as an entry whose base offset is `offset`, is stored
    /// as a blank entry instead of its record. It must depend on `data`,
    /// `offset` and the entry below alone: the leader's append decides at
    /// the entry's final place, and followers copy what it stored. `below`
    /// reads the kept conditional piece the entry just below is, if it is
    /// one; a codec asks only for a piece past a batch's first.
    fn blank_at(
        &self,
        _data: &C::D,
        _offset: Offset,
        _below: &mut dyn FnMut() -> io::Result<Option<CondPiece>>,
    ) -> io::Result<bool> {
        Ok(false)
    }

    /// The token `data` carries, when its proposer waits to hear where it
    /// was written. An append resolves it with the entry's index and term
    /// once the entry is written, before the fsync. The token is the
    /// proposer's own and lives in memory only: [`Self::encode_data`] must
    /// leave it out, so a command read back or sent to a peer has none.
    fn written_token(&self, _data: &C::D) -> Option<WrittenToken> {
        None
    }

    /// A membership as a [`RecordMark::Membership`] record's payload.
    fn encode_membership(&self, membership: &C::Membership) -> io::Result<Bytes>;

    fn decode_membership(&self, payload: &[u8]) -> io::Result<C::Membership>;

    /// A node id as the ballot file names a leader.
    fn encode_node_id(&self, node_id: &C::NodeId) -> String;

    fn decode_node_id(&self, leader: &str) -> io::Result<C::NodeId>;
}

/// The entry at `index` that holds the record. The index is given, not
/// read from the record's offset: past the offset-rule marker the two part.
/// `first_index` is the log's first index: an entry below it was purged,
/// or predates the Raft log, and is never an entry.
pub(super) fn entry_from_record<C, K>(
    codec: &K,
    index: Index,
    record: LogRecord,
    first_index: Index,
) -> io::Result<C::Entry>
where
    C: LogTypes,
    CommittedLeaderIdOf<C>: From<u64> + Deref<Target = u64>,
    K: EntryCodec<C>,
{
    if index < first_index {
        return Err(invalid(format!(
            "the entry at index {index} is below the log's first index {first_index}"
        )));
    }
    let term = term_of(record.generation, index)?;
    let payload = match record.mark {
        RecordMark::GenerationStart => {
            // The payload repeats the generation. One that disagrees with
            // the header was not written as this term's blank entry.
            let stamped = generation_of(term)?.to_be_bytes();
            if record.payload.as_ref() != stamped.as_slice() {
                return Err(invalid(format!(
                    "the generation-start record at index {index} names another generation than its header"
                )));
            }
            EntryPayload::Blank
        }
        RecordMark::Membership => {
            EntryPayload::Membership(codec.decode_membership(&record.payload)?)
        }
        _ => EntryPayload::Normal(codec.decode_data(record)?),
    };
    Ok(C::Entry::new(log_id::<C>(term, index), payload))
}

/// An entry of `C`'s log as [`record_from_entry`] takes it.
pub(crate) type LogEntry<C> = Entry<
    CommittedLeaderIdOf<C>,
    EntryPayload<<C as RaftTypeConfig>::D, <C as RaftTypeConfig>::Membership>,
>;

/// The record that holds `entry`, whose base offset is `base_offset`, and
/// the generation to stamp it with. `below` is [`EntryCodec::blank_at`]'s.
pub(crate) fn record_from_entry<C, K>(
    codec: &K,
    entry: &LogEntry<C>,
    base_offset: Offset,
    timestamp_micros: u64,
    below: &mut dyn FnMut() -> io::Result<Option<CondPiece>>,
) -> io::Result<(AppendRecord, u64)>
where
    C: LogTypes,
    CommittedLeaderIdOf<C>: From<u64> + Deref<Target = u64>,
    K: EntryCodec<C>,
{
    let generation = generation_of(**entry.log_id.committed_leader_id())?;
    let internal = |mark, payload| AppendRecord {
        payload,
        timestamp_micros,
        mark,
        publisher: None,
        headers: None,
    };
    let blank = |generation: u64| {
        internal(
            RecordMark::GenerationStart,
            Bytes::copy_from_slice(&generation.to_be_bytes()),
        )
    };
    let blanked = match &entry.payload {
        EntryPayload::Normal(data) => codec.blank_at(data, base_offset, below)?,
        _ => false,
    };
    let record = match &entry.payload {
        _ if blanked => blank(generation),
        EntryPayload::Blank => blank(generation),
        EntryPayload::Membership(membership) => {
            internal(RecordMark::Membership, codec.encode_membership(membership)?)
        }
        EntryPayload::Normal(data) => {
            let record = codec.encode_data(data)?;
            // A trim is a command: its record sets the log's head floor
            // once the entry is committed.
            if matches!(
                record.mark,
                RecordMark::GenerationStart | RecordMark::Membership
            ) {
                return Err(invalid(format!(
                    "a command was encoded as a {:?} record",
                    record.mark
                )));
            }
            record
        }
    };
    Ok((record, generation))
}
