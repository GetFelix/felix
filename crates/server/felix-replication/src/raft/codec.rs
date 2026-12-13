//! How a shard group's entries, membership and member ids are stored.

use std::collections::BTreeSet;
use std::io;
use std::sync::atomic::{AtomicU64, Ordering};

use bytes::Bytes;
use felix_storage::log::{AppendRecord, CondPiece, EntryBatch, LogRecord, RecordMark};
use felix_storage::raft_log::{EntryCodec, WrittenToken};
use serde::{Deserialize, Serialize};

use super::membership::TargetVersion;
use super::types::{Command, CondPlace, MemberId, Membership, ProducerMark, ShardTypes};

#[derive(Debug, Clone, Copy)]
pub(crate) struct ShardCodec;

/// Conditional batches the leader's append stored as blanks after they
/// passed the propose task's precondition. Expected to stay zero.
pub(crate) const BACKSTOP_BLANKS_TOTAL: &str =
    "felix_broker_raft_conditional_backstop_blanks_total";

static BACKSTOP_BLANKS: AtomicU64 = AtomicU64::new(0);

/// How many times this process's leaders stored a proposed conditional
/// batch as a blank: see [`BACKSTOP_BLANKS_TOTAL`].
#[cfg(test)]
pub(crate) fn backstop_blanks() -> u64 {
    BACKSTOP_BLANKS.load(Ordering::Relaxed)
}

fn backstop_blanked(data: &Command, index: u64) {
    BACKSTOP_BLANKS.fetch_add(1, Ordering::Relaxed);
    metrics::counter!(BACKSTOP_BLANKS_TOTAL).increment(1);
    tracing::error!(
        index,
        expected = ?data.expected,
        "a conditional write passed its precondition and missed its offset; stored a blank"
    );
}

/// A membership as a membership record's payload, in JSON. Felix's own
/// layout, so an openraft upgrade cannot change bytes already on disk.
#[derive(Debug, PartialEq, Serialize, Deserialize)]
pub(crate) struct StoredMembership {
    /// 2, or 1 from before memberships carried a target version. A reader
    /// refuses any other.
    pub(crate) version: u32,
    /// The voter sets: one, or two during a joint change.
    pub(crate) voters: Vec<BTreeSet<MemberId>>,
    /// Members that are not voters.
    pub(crate) learners: BTreeSet<MemberId>,
    /// The version of the target the membership was made from. Layout 1
    /// has none, which reads as the zero version.
    #[serde(default)]
    pub(crate) target: Option<TargetVersion>,
}

pub(crate) const MEMBERSHIP_VERSION: u32 = 2;
/// The layout without a target version.
const UNVERSIONED: u32 = 1;

impl StoredMembership {
    pub(crate) fn of(membership: &Membership) -> Self {
        Self {
            version: MEMBERSHIP_VERSION,
            voters: membership.get_joint_config().clone(),
            learners: membership.learner_ids().collect(),
            target: Some(membership.version()),
        }
    }

    pub(crate) fn membership(self) -> io::Result<Membership> {
        // Layout 2 always names a version and layout 1 never does. A
        // payload that says otherwise was not written by a build that knew
        // what the field means, and reading a missing version as zero
        // would let any target pass for newer.
        let target = match (self.version, self.target) {
            (MEMBERSHIP_VERSION, Some(target)) => target,
            (UNVERSIONED, None) => TargetVersion::default(),
            (MEMBERSHIP_VERSION, None) => {
                return Err(invalid(
                    "a layout 2 membership names no target version".into(),
                ));
            }
            (UNVERSIONED, Some(_)) => {
                return Err(invalid(
                    "a layout 1 membership names a target version".into(),
                ));
            }
            (other, _) => {
                return Err(invalid(format!(
                    "membership layout {other} is not one this build reads"
                )));
            }
        };
        Ok(Membership::new(self.voters, self.learners, target))
    }
}

impl EntryCodec<ShardTypes> for ShardCodec {
    fn encode_data(&self, data: &Command) -> io::Result<AppendRecord> {
        // The marker's frame carries nothing, so anything else it named
        // would be dropped on the way to disk.
        if data.offset_rule {
            if !data.is_bare_marker() {
                return Err(invalid("an offset-rule marker names something else".into()));
            }
            return Ok(AppendRecord {
                payload: Bytes::new(),
                timestamp_micros: data.timestamp_micros,
                mark: RecordMark::OffsetRule,
                publisher: None,
                headers: None,
            });
        }
        if data.packed > 0 {
            return encode_batch(data);
        }
        if data.trim.is_some() && data.producer.is_some() {
            return Err(invalid("a trim names a producer".into()));
        }
        // A trim's record is its headers; it has no block of its own.
        if data.trim.is_some() && (data.publisher.is_some() || data.headers.is_some()) {
            return Err(invalid("a trim names a publisher or headers".into()));
        }
        if data.commit && (data.trim.is_some() || data.producer.is_some()) {
            return Err(invalid("a commit names a trim or a producer".into()));
        }
        if data.group
            && (data.commit
                || data.trim.is_some()
                || data.producer.is_some()
                || data.expected.is_some()
                || data.publisher.is_some()
                || data.headers.is_some())
        {
            return Err(invalid(
                "a group write names a commit, a trim, a producer, an offset, a publisher or headers"
                    .into(),
            ));
        }
        // Readers apply the whole-batch rule to the piece mark alone, so it
        // must not share a record with any other meaning.
        if let Some(cond) = data.cond
            && (data.trim.is_some()
                || data.commit
                || data.group
                || data.producer.is_some()
                || cond.len < 2
                || cond.position >= cond.len)
        {
            return Err(invalid(format!(
                "a conditional piece {}/{} names a trim, a commit, a group or a producer, or is no batch's",
                cond.position, cond.len
            )));
        }
        Ok(AppendRecord {
            payload: data.payload.clone(),
            timestamp_micros: data.timestamp_micros,
            mark: match data.trim {
                _ if let Some(CondPlace { position, len }) = data.cond => {
                    RecordMark::CondPiece(CondPiece { position, len })
                }
                Some(floor) => RecordMark::Trim { floor },
                None if data.commit => RecordMark::Commit,
                None if data.group => RecordMark::Group,
                None => ProducerMark::record_mark(data.producer),
            },
            publisher: data.publisher.clone(),
            headers: data.headers.clone(),
        })
    }

    fn decode_data(&self, record: LogRecord) -> io::Result<Command> {
        // Refused here too, so a record no leader would send is never served.
        if record.mark.is_group() && (record.publisher.is_some() || record.headers.is_some()) {
            return Err(invalid(
                "a group record names a publisher or headers".into(),
            ));
        }
        if record.mark.is_offset_rule() && (record.publisher.is_some() || record.headers.is_some())
        {
            return Err(invalid(
                "an offset-rule marker names a publisher or headers".into(),
            ));
        }
        if let RecordMark::Batch(batch) = record.mark {
            return decode_batch(batch, record);
        }
        let trim = match record.mark {
            RecordMark::Trim { floor } => Some(floor),
            _ => None,
        };
        let cond = match record.mark {
            RecordMark::CondPiece(CondPiece { position, len }) => Some(CondPlace { position, len }),
            _ => None,
        };
        Ok(Command {
            offset_rule: record.mark.is_offset_rule(),
            timestamp_micros: record.timestamp_micros,
            payload: record.payload,
            producer: ProducerMark::of_record(record.mark)?,
            expected: None,
            trim,
            commit: record.mark.is_commit(),
            group: record.mark.is_group(),
            publisher: record.publisher,
            headers: record.headers,
            written: None,
            cond,
            packed: 0,
        })
    }

    fn blank_at(
        &self,
        data: &Command,
        offset: u64,
        below: &mut dyn FnMut() -> io::Result<Option<CondPiece>>,
    ) -> io::Result<bool> {
        let blank = data.blank_at(offset) || data.misses_its_run(below)?;
        // Only the leader's own append of a proposed command carries a
        // token, and the propose task sends every conditional batch with a
        // log-id precondition. A blank here means that check let through a
        // write that misses its offset. Counted once per batch, at its first
        // piece, which a blanked batch always has.
        if blank && data.written.is_some() && data.cond.is_none_or(|cond| cond.position == 0) {
            backstop_blanked(data, offset);
        }
        Ok(blank)
    }

    fn written_token(&self, data: &Command) -> Option<WrittenToken> {
        data.written.clone()
    }

    fn encode_membership(&self, membership: &Membership) -> io::Result<Bytes> {
        serde_json::to_vec(&StoredMembership::of(membership))
            .map(Bytes::from)
            .map_err(io::Error::other)
    }

    fn decode_membership(&self, payload: &[u8]) -> io::Result<Membership> {
        serde_json::from_slice::<StoredMembership>(payload)
            .map_err(|err| invalid(format!("a membership record does not parse: {err}")))?
            .membership()
    }

    fn encode_node_id(&self, node_id: &MemberId) -> String {
        node_id.to_string()
    }

    fn decode_node_id(&self, leader: &str) -> io::Result<MemberId> {
        // A broker id may hold a `#`, a copy id cannot.
        let (broker, copy) = leader
            .rsplit_once('#')
            .ok_or_else(|| invalid(format!("{leader:?} names no member")))?;
        let copy = copy
            .parse()
            .map_err(|_| invalid(format!("{leader:?} names no member")))?;
        Ok(MemberId::new(broker, copy))
    }
}

/// A batch entry as its record: the packed records under a batch mark that
/// names the producer's whole batch, if any. Its shape is checked here and
/// again where the frame is built, so a command no frame can hold is never
/// handed to the log.
fn encode_batch(data: &Command) -> io::Result<AppendRecord> {
    let mark = batch_mark(data)?;
    Ok(AppendRecord {
        payload: data.payload.clone(),
        timestamp_micros: data.timestamp_micros,
        mark: RecordMark::Batch(mark),
        publisher: None,
        headers: None,
    })
}

/// The batch mark of `data`, a batch entry, or why it is not one a leader
/// proposes: fewer than two records, a publisher or headers outside its
/// records, a kind of entry that holds one record, or a producer mark that
/// is not the whole batch's.
pub(crate) fn batch_mark(data: &Command) -> io::Result<EntryBatch> {
    let shaped = data.packed >= 2
        && data.publisher.is_none()
        && data.headers.is_none()
        && data.trim.is_none()
        && !data.commit
        && !data.group
        && !data.offset_rule
        && data.cond.is_none()
        && !(data.producer.is_some() && data.expected.is_some())
        && data
            .producer
            .is_none_or(|mark| mark.position == 0 && mark.len == data.packed);
    if !shaped {
        return Err(invalid(format!(
            "a batch entry of {} records is not one a leader proposes",
            data.packed
        )));
    }
    Ok(EntryBatch {
        count: data.packed,
        sequenced: data.producer.is_some(),
        producer_id: data.producer.map_or(0, |mark| mark.producer_id),
        sequence: data.producer.map_or(0, |mark| mark.sequence),
    })
}

/// The command a batch entry's record holds. Read back from the log it
/// holds only the outcome, so no `expected`.
fn decode_batch(batch: EntryBatch, record: LogRecord) -> io::Result<Command> {
    if batch.count < 2 || record.publisher.is_some() || record.headers.is_some() {
        return Err(invalid(format!("{batch:?} is not a batch entry's record")));
    }
    let producer = batch.sequenced.then_some(ProducerMark {
        producer_id: batch.producer_id,
        sequence: batch.sequence,
        position: 0,
        len: batch.count,
    });
    Ok(Command {
        timestamp_micros: record.timestamp_micros,
        payload: record.payload,
        producer,
        expected: None,
        trim: None,
        commit: false,
        group: false,
        publisher: None,
        headers: None,
        written: None,
        cond: None,
        offset_rule: false,
        packed: batch.count,
    })
}

pub(crate) fn invalid(message: String) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}
