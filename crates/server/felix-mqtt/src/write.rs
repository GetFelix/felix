//! What the listener needs of the broker to write a PUBLISH.
//!
//! The broker service implements [`Writes`] over the broker's own publish
//! path, the way the Kafka listener's `Cluster` does. The listener decides
//! what to write and when to answer; the implementation decides whether this
//! broker may write the shard and when the write counts as acknowledged.
//! `docs/mqtt-design.md`, "Publishing".

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;

use crate::auth::Credential;
use crate::mount::MountedTopic;

/// One MQTT message as a Felix record.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Record {
    /// The application payload, untouched.
    pub payload: Bytes,
    /// The record's key and headers block (`felix_wire::RecordHeaders`): the
    /// topic as the key, and the message's fields as headers.
    pub headers: Bytes,
}

/// Records for one shard, written as one idempotent producer batch.
#[derive(Debug, Clone)]
pub struct WriteBatch {
    pub tenant_id: Arc<str>,
    /// The connection's token, which a forward to the shard's owner carries
    /// for the owner to check. `None` for an anonymous connection.
    pub credential: Option<Credential>,
    pub target: MountedTopic,
    /// The connection's producer id.
    pub producer_id: u64,
    /// The batch's producer sequence on this shard: the count of batches
    /// written to it so far, from zero, or of records when
    /// [`Writes::sequence_per_record`] says so. Then each record is its own
    /// sequence, this one and the ones after it.
    pub sequence: u64,
    pub records: Vec<Record>,
    /// Whether to wait for the stream's consistency level after the write: a
    /// majority on a `Quorum` stream. Off for a batch with nothing to
    /// acknowledge.
    pub acknowledged: bool,
}

/// Why nothing was written.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Refusal {
    /// Another broker owns the shard, or this one does not hold it right now.
    NotOwner,
    /// This broker does not accept record headers, which every MQTT message
    /// carries.
    HeadersDisabled,
    /// The mounted stream is gone, not durable, or closing.
    StreamUnavailable,
    /// The shard's owner checked the connection's token again on a forwarded
    /// publish and refused it: revoked, expired, or no `stream.publish` there.
    NotAuthorized,
    /// A record is larger than the shard's replication can carry. Sending
    /// it again cannot succeed.
    TooLarge,
    /// The tenant or the namespace is at its storage quota.
    StorageQuota,
    /// The leader's disk is below its reserve.
    DiskLow,
}

/// Why a batch has no acknowledgement.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WriteError {
    /// Nothing was written, so the client may be told.
    Refused(Refusal),
    /// The batch may or may not be in the log: leadership moved, a majority
    /// did not answer in time, the write failed partway, or a forward's
    /// answer was lost and re-sending it did not settle the question. The
    /// client must not be told either way; the connection is closed and the
    /// client sends the message again. The text is the reason counted.
    OutcomeUnknown(&'static str),
    /// Only from a broker that numbers each record
    /// ([`Writes::sequence_per_record`]): the first `written` records are
    /// written as the batch would have been, and the rest ended as `rest`
    /// says.
    Partly { written: usize, rest: Unwritten },
}

/// How the records after a [`WriteError::Partly`] batch's written ones
/// ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Unwritten {
    Refused(Refusal),
    OutcomeUnknown(&'static str),
}

/// Callback handed to [`Writes::write_then`] so the broker can deliver the
/// write's outcome as soon as durability holds and then finish post-commit
/// fanout release inline on the caller's task.
pub struct WriteAnswer(Box<dyn FnOnce(Result<(), WriteError>) + Send>);

impl WriteAnswer {
    pub fn new(answer: impl FnOnce(Result<(), WriteError>) + Send + 'static) -> Self {
        Self(Box::new(answer))
    }

    pub fn send(self, result: Result<(), WriteError>) {
        (self.0)(result);
    }
}

/// The broker's side of a PUBLISH.
#[async_trait]
pub trait Writes: Send + Sync {
    /// A producer id no other producer holds, for a new connection.
    fn new_producer_id(&self) -> u64;

    /// Count `records` records of `bytes` payload against the tenant's publish
    /// quota and say how long to stop reading the connection to stay within
    /// it. MQTT has no throttle field, so the delay is the only answer.
    fn admit_produce(&self, tenant_id: &str, records: u64, bytes: u64) -> Duration;

    /// Whether each record of a batch takes a producer sequence of its own,
    /// so a written batch moves the shard's next sequence on by its record
    /// count rather than by one. A broker that runs Raft shards says so and
    /// writes a batch as that many one-record batches, the way a Kafka
    /// producer's records are numbered, so a leader change never leaves part
    /// of a batch.
    fn sequence_per_record(&self) -> bool {
        false
    }

    /// The most bytes a record's payload and headers may take together. The
    /// listener refuses a larger one with [`Refusal::TooLarge`] when it comes
    /// in, so the records batched with it are still written.
    fn max_record_bytes(&self) -> usize {
        usize::MAX
    }

    /// Whether a publish may have to be forwarded to another broker: this one
    /// forwards and its cluster lists more than one broker. A forward carries
    /// the connection's token for the owner to check, so while this holds the
    /// listener refuses a `CONNECT` that has none to carry.
    fn may_forward(&self) -> bool {
        false
    }

    /// Write the batch and return once it has what the stream's consistency
    /// asks for, when `batch.acknowledged`: the leader's durable write under
    /// the fsync policy, and on a `Quorum` stream a majority as well. Never
    /// earlier, because the caller sends `PUBACK` when this returns.
    async fn write(&self, batch: WriteBatch) -> Result<(), WriteError>;

    /// [`Self::write`], reporting the outcome through `answer` as soon as it
    /// is known and then running any remaining fanout release work inline on
    /// this task instead of spawning a release task.
    async fn write_then(&self, batch: WriteBatch, answer: WriteAnswer) {
        answer.send(self.write(batch).await);
    }
}

/// Writes nothing: every batch is refused as owned elsewhere.
pub struct NoWrites;

#[async_trait]
impl Writes for NoWrites {
    fn new_producer_id(&self) -> u64 {
        1
    }

    fn admit_produce(&self, _tenant_id: &str, _records: u64, _bytes: u64) -> Duration {
        Duration::ZERO
    }

    async fn write(&self, _batch: WriteBatch) -> Result<(), WriteError> {
        Err(WriteError::Refused(Refusal::NotOwner))
    }
}
