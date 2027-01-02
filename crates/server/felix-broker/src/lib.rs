//! The broker core: streams, caches and queues over one log.
//!
//! **Start at [`Broker`].** It owns every stream and cache this process
//! serves, and the publish path runs through it: [`Broker::claim_publish`]
//! takes offsets and a place in the commit order, [`Broker::complete_publish`]
//! makes the record durable and fans it out. A [`StreamHandle`] is the cached
//! lookup a hot publish path holds instead of resolving the stream again.
//!
//! This crate is the *logic*, not the process. It has no sockets and no
//! control-plane client: `services/felix-broker-service` wires those around it. That split
//! is why the semantics can be tested without a network.
//!
//! # One log, three semantics
//!
//! A stream is the log read forward, a cache is a key-to-latest-value
//! projection of it, and a queue is a cursor over it. They are not three
//! subsystems:
//!
//! - [`Subscription`] and [`Cursor`] read the log forward.
//! - [`CacheWatchHub`] delivers each applied write in the shard's write order.
//! - [`RaftGroups`] is the queue: a claim, an acknowledgement, a redelivery
//!   after a visibility timeout, and an offset given up on, each written as
//!   an entry in the stream shard's own log.
//! - [`replication`] stores what a leader shipped, on a follower.
//! - [`DurableStorage`] is the disk-backed side, for streams created
//!   `durable: true`.
//!
//! Apart from [`replication`] and [`timings`], everything public is
//! re-exported at the crate root, so downstream code writes
//! `felix_broker::<Name>`.
//!
//! # Invariants worth knowing before changing anything here
//!
//! Offsets are taken *before* the durability wait, so a batch claims its place
//! in the stream's order the instant its offsets are consumed; `CommitSequencer`
//! in `felix-storage` then makes later publishes wait behind earlier ones
//! whether those succeed, fail, or are cancelled. Fanout happens *after*
//! durability. Reordering those steps is almost always a bug — see
//! `docs/architecture.md`.

mod broker;
mod cache;
mod commit;
mod durable;
mod error;
mod handoff;
mod queue;
mod storage_guard;
mod stream;
mod telemetry;

pub mod replication;
#[cfg(any(test, feature = "test-support"))]
pub mod timer_probe;
pub mod timings;

pub use broker::{
    Attribution, Broker, CacheMetadata, ClaimedPublish, CommittedOffsets, ConsistencyLevel,
    EngineLogs, FollowerReads, IdempotentClaim, IdempotentOutcome, IdempotentProposal, LogDelivery,
    LogKind, MountedStream, OwedRecords, OwedSequences, ProducerTurn, ProposalCommitted,
    ProposalFailed, ProposedPublish, ProposedTrim, PublishOutcome, RECORD_SEQUENCE_WRAP,
    RecordsClaim, SequenceReuse, StreamHandle, StreamMetadata, TrimFailed, TrimOutcome, TrimStep,
    encoded_stream_entry_bytes,
};
pub use error::{BrokerError, NotReadable, Result};
pub use handoff::{ShardHandoff, ShardMoved};

// Streams.
pub use broker::{
    Cursor, HistoryRange, JoinOffsets, ReadPage, ResumedSubscription, RingRecord, SubscriptionPage,
};
pub use felix_wire::StartPosition;
pub use stream::{
    ANSWERED_AHEAD, DeliveryEnvelope, FrameShape, HeldBytes, ReadBound, ReadBounds, SubQueuePolicy,
    SubscriberDrops, SubscriberOwner, SubscriberStats, Subscription, SubscriptionGuard,
    SubscriptionReceiver,
};

// Atomic commits.
pub use broker::StateRead;
pub use commit::{CommitRecord, StateOp, client_record, commit_ops_overhead};

// Caches.
pub use cache::{CacheChangeEvent, CacheWatchFilter, CacheWatchHub, CacheWatchSubscription};

// Queues.
pub use queue::{
    ClaimHolder, ClaimState, Claimed, Claims, ClaimsSetting, CreatedBy, CreationToken, Fenced,
    Folded, FreshGroups, GroupConsensus, GroupConsumer, GroupEntry, GroupKey, GroupOp,
    GroupSettings, GroupSnapshot, GroupState, GroupTable, Proposed, RaftGroups, Seek, ShardGroups,
    TableRefused,
};

// Durability.
pub use durable::{DurableStorage, StreamLog, append_time_now};
pub use storage_guard::{
    DiskRoom, GroupRequest, HOLD_HIGH_DURATION, LocalShardSample, MIN_SHARD_STORAGE_BYTES,
    NamespaceAnswerInput, PendingWrite, ShardAnswerInput, ShardQuotaKey, StorageAnswerInput,
    StorageGuard, StorageLimit, TenantAnswerInput,
};
