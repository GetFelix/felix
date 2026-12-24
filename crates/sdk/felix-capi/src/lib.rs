//! A C ABI over the Felix Rust client.
//!
//! This is what the Go and C# SDKs will bind to, and it can be used from C
//! directly. Like the Python and Node bindings it wraps `felix-client`, so
//! reconnection, redirect-following and error classes exist once.
//!
//! The rules every function follows:
//!
//! - Handles are opaque pointers. Each one the library returns has a matching
//!   `*_free` function, and nothing else frees it.
//! - Calls that talk to the broker return at once and report their result to
//!   a callback, exactly once. The returned [`FelixStatus`] only says whether
//!   the call was accepted; when it was not, [`felix_last_error_message`]
//!   describes why, for the calling thread.
//! - No Rust panic crosses the boundary. A panic becomes
//!   [`FELIX_STATUS_PANIC`].
//! - Each client owns its Tokio runtime, so a caller needs no async runtime
//!   of its own. Callbacks run on its threads.
//!
//! The crate README explains the model and why it was chosen.
//!
//! `include/felix.h` is generated from this crate by cbindgen and checked in;
//! `task capi:header` regenerates it.

mod admin;
mod boundary;
mod cache;
mod cache_watch;
mod cancel;
mod client;
mod commit;
mod completion;
mod error;
mod event;
mod feed;
mod groups;
mod headers;
mod identity;
mod producer;
mod publish;
mod read;
mod sharded;
mod status;
#[cfg(test)]
mod stub_broker;
mod subscription;
mod token;
mod topology;
mod trim;
mod tuning;
mod version;

pub use admin::{
    FELIX_KIND_CACHE, FELIX_KIND_STREAM, FELIX_ROUTING_JUMP_HASH, FELIX_ROUTING_MODULO,
    FELIX_SUPPORTS_ACK_ON_COMMIT, FELIX_SUPPORTS_CACHE_SHARDS, FELIX_SUPPORTS_INSPECT,
    FELIX_SUPPORTS_SHARD_OWNERS, FELIX_SUPPORTS_STREAM_SHARDS, FELIX_SUPPORTS_TOPOLOGY,
    FelixJsonCallback, FelixRoutingCallback, FelixShardKind, FelixShardRouting,
    FelixSubscriptionFilter, FelixSubscriptionsCallback, FelixSupportsCallback,
    felix_client_cache_shards, felix_client_inspect_shard, felix_client_list_subscriptions,
    felix_client_shard_owners, felix_client_stream_routing, felix_client_supports,
    felix_client_topology,
};
pub use cache::{
    FELIX_IF_ABSENT, FELIX_IF_VERSION, FelixCacheCondition, FelixConditionCallback,
    FelixCounterCallback, FelixLeaseCallback, FelixValueCallback, FelixVersionedCallback,
    felix_client_cache_delete, felix_client_cache_delete_if, felix_client_cache_get,
    felix_client_cache_get_versioned, felix_client_cache_put, felix_client_cache_put_if,
    felix_client_cache_put_if_lease, felix_client_counter_add, felix_client_counter_get,
};
pub use cache_watch::{
    FELIX_WATCH_CHANGE, FELIX_WATCH_KEY, FELIX_WATCH_LAGGED, FELIX_WATCH_PREFIX,
    FELIX_WATCH_SHARD_CLOSED, FELIX_WATCH_SHARD_MOVED, FELIX_WATCH_STATE_COMPLETE, FelixCacheWatch,
    FelixCacheWatchCallback, FelixWatchFilter, FelixWatchItem, FelixWatchItemCallback,
    FelixWatchItemKind, felix_cache_watch_free, felix_cache_watch_next,
    felix_cache_watch_reconnects, felix_cache_watch_resume_offsets,
    felix_cache_watch_retained_count, felix_client_watch_cache, felix_client_watch_cache_sharded,
};
pub use cancel::{
    FelixCancelToken, felix_cancel_token_cancel, felix_cancel_token_free, felix_cancel_token_new,
};
pub use client::{
    FelixClient, FelixConnectCallback, FelixConnectOptions, FelixEndpointsCallback,
    felix_client_connect, felix_client_connect_with, felix_client_endpoints, felix_client_flush,
    felix_client_free,
};
pub use commit::{
    FELIX_COMMIT_DELETE, FELIX_COMMIT_ENQUEUE, FELIX_COMMIT_PUBLISH, FELIX_COMMIT_PUT,
    FelixCommitCallback, FelixCommitOp, FelixCommitOpKind, FelixConditionalCallback,
    FelixStateCallback, FelixStateValue, felix_client_commit, felix_client_commit_if,
    felix_client_commit_if_on_shard, felix_client_commit_on_shard, felix_client_publish_if,
    felix_client_publish_if_on_shard, felix_client_state_get, felix_client_state_get_on_shard,
};
pub use error::{
    FELIX_CURSOR_IN_FUTURE, FELIX_CURSOR_TOO_OLD, FELIX_RETRY_AFTER, FELIX_RETRY_FATAL,
    FELIX_RETRY_NOW, FELIX_RETRY_OUTCOME_UNKNOWN, FELIX_RETRY_REDIRECT, FelixBrokerError,
    FelixCursorError, FelixRetry, FelixShardLoss, felix_last_broker_error, felix_last_cursor_error,
    felix_last_error_message, felix_last_error_shard, felix_last_lag_error,
    felix_last_record_broker_error, felix_last_shard_loss, felix_last_write_was_cancelled,
};
pub use event::{
    FELIX_SKIP_LOST_IN_REFORM, FELIX_SKIP_REMOVED, FELIX_SKIP_SKIPPED_BY_REFORM,
    FELIX_SKIP_UNKNOWN, FelixEvent, FelixSkipReason, felix_event_free, felix_event_header,
    felix_event_header_count, felix_event_key, felix_event_offset, felix_event_payload,
    felix_event_publisher, felix_event_skip_reason, felix_event_skipped_before,
    felix_event_timestamp,
};
pub use groups::{
    FelixDeletedCallback, FelixDoneCallback, FelixExtendCallback, FelixGroupInfo,
    FelixGroupInfoCallback, FelixGroupInfosCallback, FelixGroupPollCallback, FelixGroupPosition,
    FelixGroupPositionCallback, FelixGroupPositionsCallback, FelixGroupRecord,
    FelixOffsetsCallback, FelixShardedGroup, FelixShardedGroupCallback,
    FelixShardedGroupPollCallback, FelixShardedGroupRecord, FelixShardsCallback,
    felix_client_group_ack, felix_client_group_create, felix_client_group_create_stream,
    felix_client_group_dead_letter, felix_client_group_dead_letters, felix_client_group_delete,
    felix_client_group_delete_stream, felix_client_group_describe,
    felix_client_group_describe_stream, felix_client_group_discard, felix_client_group_extend,
    felix_client_group_nack, felix_client_group_poll, felix_client_group_redrive,
    felix_client_group_seek, felix_client_group_seek_stream, felix_client_group_sharded,
    felix_client_stream_shards, felix_sharded_group_free, felix_sharded_group_poll,
    felix_sharded_group_shards,
};
pub use headers::{
    FelixHeader, FelixRecord, felix_client_publish_batch_with_headers,
    felix_client_publish_with_headers,
};
pub use identity::{felix_client_with_identity, felix_client_with_identity_provider};
pub use producer::{
    FelixHanded, FelixHandedCallback, FelixProducer, FelixProducerCallback,
    felix_client_idempotent_producer, felix_handed_done, felix_handed_free, felix_handed_offset,
    felix_producer_abandon_in_doubt, felix_producer_close, felix_producer_free,
    felix_producer_hand_off_abandon, felix_producer_hand_off_batch,
    felix_producer_hand_off_batches, felix_producer_id, felix_producer_id_for,
    felix_producer_publish, felix_producer_publish_batches,
};
pub use publish::{
    FELIX_ACK_NONE, FELIX_ACK_PER_BATCH, FELIX_ACK_PER_MESSAGE, FELIX_DELIVERY_AT_LEAST_ONCE,
    FELIX_DELIVERY_AT_MOST_ONCE, FelixAckMode, FelixBatchCallback, FelixDelivery,
    FelixPublishCallback, FelixRecordResult, felix_client_publish, felix_client_publish_batch,
    felix_client_publish_on_shard, felix_client_publish_records,
};
pub use read::{FelixPageCallback, FelixStreamRecord, felix_client_read};
pub use sharded::{
    FELIX_SHARD_LOST, FELIX_SHARD_MOVED, FELIX_SHARD_NONE, FELIX_SHARD_RECORD,
    FELIX_SHARD_RECOVERED, FELIX_SHARD_STREAM_DELETED, FelixShardItemCallback, FelixShardItemKind,
    FelixShardedSubscribeCallback, FelixShardedSubscription, felix_client_resubscribe_sharded,
    felix_client_subscribe_sharded, felix_client_subscribe_sharded_from, felix_sharded_next,
    felix_sharded_positions, felix_sharded_resume_offsets, felix_sharded_shards,
    felix_sharded_subscription_free,
};
pub use status::{
    FELIX_STATUS_AUTH, FELIX_STATUS_CANCELLED, FELIX_STATUS_CLOSED, FELIX_STATUS_CONNECTION,
    FELIX_STATUS_CURSOR, FELIX_STATUS_DROPPED, FELIX_STATUS_ERROR, FELIX_STATUS_INVALID_ARGUMENT,
    FELIX_STATUS_LAGGED, FELIX_STATUS_NOT_FOUND, FELIX_STATUS_OK, FELIX_STATUS_OUTCOME_UNKNOWN,
    FELIX_STATUS_OVERLOADED, FELIX_STATUS_PANIC, FELIX_STATUS_SHARD_UNAVAILABLE,
    FELIX_STATUS_TIMEOUT, FELIX_STATUS_UNSUPPORTED, FelixStatus,
};
pub use subscription::{
    FELIX_CLOSE_ENDED, FELIX_CLOSE_FAILED, FELIX_CLOSE_OPEN, FELIX_CLOSE_REACHED_END,
    FELIX_CLOSE_STREAM_DELETED, FELIX_START_EARLIEST, FELIX_START_LATEST, FELIX_START_OFFSET,
    FelixCloseReason, FelixEventCallback, FelixOffsetCallback, FelixStartKind,
    FelixSubscribeCallback, FelixSubscription, felix_client_offset_for_time,
    felix_client_subscribe, felix_client_subscribe_range, felix_subscription_close_reason,
    felix_subscription_free, felix_subscription_live_offset, felix_subscription_moves,
    felix_subscription_next, felix_subscription_queue_capacity, felix_subscription_reconnects,
    felix_subscription_start_offset, felix_subscription_stream_deleted,
};
pub use token::{
    FelixTokenFetch, FelixTokenRelease, FelixTokenReply, felix_token_reply_err,
    felix_token_reply_ok,
};
pub use topology::{
    FelixConnectionsCallback, FelixCountCallback, felix_client_connections_per_node,
    felix_client_refresh_topology,
};
pub use trim::{FelixTrimCallback, FelixTrimOutcome, felix_client_trim_before};
pub use tuning::{
    FELIX_QUEUE_BLOCK, FELIX_QUEUE_DEFAULT, FELIX_QUEUE_DROP_NEW, FELIX_QUEUE_DROP_OLD,
    FELIX_SHARDING_DEFAULT, FELIX_SHARDING_HASH_STREAM, FELIX_SHARDING_ROUND_ROBIN,
    FelixPublishSharding, FelixSubQueuePolicy,
};
pub use version::felix_version;
