//! Control-plane data model module.
//!
//! Re-exports the core tenant/namespace/stream/cache/node models and change
//! payloads used by the API and store layers.
mod cache;
mod delete_fence;
mod encryption_key;
mod incarnation;
pub(crate) mod mount;
mod namespace;
mod node;
mod shard;
#[cfg(test)]
pub(crate) use shard::ELECTION_GENERATION_WINDOW;
mod storage_limit;
mod stream;
mod tenant;

pub use cache::{Cache, CacheChange, CacheChangeOp, CacheKey, CachePatchRequest, CacheTombstone};
pub(crate) use cache::{
    default_cache_replication_factor, default_cache_shards, deleted_cache_payload,
};
pub use delete_fence::{FencedShard, IssuedTargets, StreamDeleteFence};
pub use encryption_key::{
    BehindTenant, CensusVersion, EncryptionKeysSnapshot, KeyRetirement, ResealEncryptionKeyRequest,
    RetireBlock, RetireBlockReason, RetireOutcome, RetiredEncryptionKey, TenantEncryptionKey,
    TenantEncryptionKeys, TenantKeyCensus,
};
pub(crate) use felix_authz::validate_identifier;
pub(crate) use incarnation::{next_incarnation, proposed_incarnation};
pub use namespace::{Namespace, NamespaceChange, NamespaceChangeOp, NamespaceKey};
pub(crate) use node::validate_storage_id;
pub use node::{
    DeclaredDead, Node, NodeCapacity, NodeChange, NodeChangeOp, NodeLifecycle, NodePatchRequest,
    NodeSpec, NodeStatus, NodeValidationError, PlacementAck, RootSequence,
};
pub use shard::AbandonEpochStart;
pub(crate) use shard::AbandonError;
pub(crate) use shard::{
    AloneFacts, Learning, ShardOwner, first_generation, generation_at_least, previous_generation,
};
pub use shard::{
    MoveReason, PendingSet, PlacedInEpoch, RaftBases, RaftEpochBase, RaftFloor, RaftFloorError,
    RaftFloorReport, RaftFormed, RaftGroupRecord, RaftLeader, RaftLogId, RaftOrdered, RaftSeed,
    RaftTarget, RaftTargetError, RaftVoters, Readmitted, ReformEpochStart, ReformRecordError,
    SealOrderError, SealReport, SealReportError, SealedSideLog, ShardAssignment,
    ShardAssignmentChange, ShardAssignmentChangeOp, ShardKey, ShardKind, ShardState, ShardSwitch,
    ShardValidationError,
};
pub use storage_limit::{StorageLimits, TenantStorageLimit};
pub(crate) use stream::deleted_stream_payload;
pub use stream::{
    ConsistencyLevel, DeliveryGuarantee, RetentionPolicy, Stream, StreamChange, StreamChangeOp,
    StreamKey, StreamKind, StreamPatchRequest, StreamRouting, StreamTombstone,
};
pub(crate) use stream::{default_replication_factor, new_consistency};
pub use tenant::{Tenant, TenantChange, TenantChangeOp};
