//! Wire format for framing Felix protocol messages.
//!
//! Defines the frame header layout, message enums, and JSON/binary encoders
//! used by broker and client transports to communicate over QUIC.
//!
//! # Design notes
//! The format balances readability (JSON control frames) with throughput
//! (binary batch frames) while enforcing size limits for safety.
//!
//! # Module layout
//! - The client protocol: [`Frame`] and its header flags, the feature bits,
//!   the [`Message`] enum and its JSON codec, the hand-rolled [`text`] writer
//!   for the publish-batch hot path, the [`binary`] codec for batches
//!   and for cache, counter and group operations, and the
//!   [`RecordHeaders`] block a record's key and headers travel in. All but
//!   `text` and `binary` are re-exported at the crate root.
//! - [`internal`]: the protocol brokers speak to each other.
//! - [`routing`]: which shard a routing key belongs to.

mod client;
mod error;

pub mod internal;
pub mod routing;

pub use client::ack_durability::{AckCopies, AckDurability, AckFsync, AckPoint};
pub use client::baseline::{
    BROKER_BASELINE_FEATURES, BROKER_BASELINE_FEATURES_HI, BROKER_BASELINE_FLAGS,
    BROKER_BASELINE_FLAGS_EXT, CLIENT_BASELINE_FEATURES, CLIENT_BASELINE_FEATURES_HI,
    CLIENT_BASELINE_FLAGS, baseline_auth, baseline_auth_ok, broker_missing_baseline,
    client_missing_baseline,
};
pub use client::binary;
pub use client::error_code::{
    ErrorCode, ErrorDetail, RetryClass, feature_reason, limit_reason, shard_unavailable_reason,
    trim_reason,
};
pub use client::features::{
    FEATURE_ACK_DURABILITY, FEATURE_ACK_ON_COMMIT, FEATURE_ATOMIC_COMMIT,
    FEATURE_CACHE_CONDITIONAL, FEATURE_CACHE_DELETE, FEATURE_CACHE_SHARDS, FEATURE_CACHE_WATCH,
    FEATURE_CACHE_WATCH_RETAINED, FEATURE_CONSUMER_GROUP, FEATURE_COUNTERS, FEATURE_ERROR_CODES,
    FEATURE_EXPLICIT_SHARD, FEATURE_EXTENDED, FEATURE_GROUP_ADMIN, FEATURE_GROUP_CLAIM_CONTROL,
    FEATURE_GROUP_CONSUMER, FEATURE_GROUP_DEAD_LETTERS, FEATURE_GROUP_PUBLISHER,
    FEATURE_GROUP_SKIPPED, FEATURE_HEAD_TRIM, FEATURE_IDEMPOTENT_PRODUCER, FEATURE_INSPECT,
    FEATURE_LEADER_CLAIMS, FEATURE_LEASE_TOKEN, FEATURE_PUBLISH_ANSWER_ON_COMPLETION,
    FEATURE_PUBLISH_CONDITIONAL, FEATURE_PUBLISH_PIPELINE, FEATURE_PUBLISH_WIDTH,
    FEATURE_RECORD_TIMESTAMPS, FEATURE_REDIRECT, FEATURE_SEQUENCE_REUSED, FEATURE_SHARD_MOVED,
    FEATURE_SHARD_OWNERS, FEATURE_STREAM_DELETED, FEATURE_STREAM_PUBLISH_WINDOW,
    FEATURE_STREAM_READ, FEATURE_STREAM_SHARDS, FEATURE_SUBSCRIBE_END, FEATURE_SUBSCRIBE_QUEUE,
    FEATURE_SUBSCRIPTION_DROPPED, FEATURE_SUBSCRIPTION_LAGGED, FEATURE_TOPOLOGY,
    FEATURE_UNSUPPORTED, KNOWN_FEATURES, KNOWN_FEATURES_HI, answer_features, offer_features,
    peer_features_hi, supports_feature,
};
pub use client::flags::{
    EXT_BINARY_OP, EXT_PUBLISH_SHARD, EXT_RECORD_HEADERS, FLAG_BINARY_EVENT_BATCH,
    FLAG_BINARY_EVENT_BATCH_SHARED, FLAG_BINARY_PUBLISH_ACK, FLAG_BINARY_PUBLISH_ACK_CODE,
    FLAG_BINARY_PUBLISH_ACK_DETAIL, FLAG_BINARY_PUBLISH_ACK_OFFSET, FLAG_BINARY_PUBLISH_ACK_OWNER,
    FLAG_BINARY_PUBLISH_ACKED, FLAG_BINARY_PUBLISH_BATCH, FLAG_BINARY_PUBLISH_IDEMPOTENT,
    FLAG_BINARY_PUBLISH_KEYED, FLAG_EVENT_BATCH_OFFSETS, FLAG_EVENT_BATCH_PUBLISHER,
    FLAG_EVENT_BATCH_SKIPPED, FLAG_EVENT_BATCH_TIMESTAMPS, FLAG_EXTENDED, KNOWN_EXT_FLAGS,
    KNOWN_FLAGS, ORIGINAL_V1_FLAGS, answer_flags, has_unknown_flags, offer_flags, peer_flags_ext,
    supports,
};
pub use client::frame::{CLIENT_ALPN, Frame, FrameHeader, MAGIC, VERSION};
pub use client::message::{
    AckMode, BrokerEndpoint, CacheCondition, CursorErrorReason, GroupClaims, GroupRecord,
    InspectedAssignment, InspectedFence, InspectedLease, InspectedRaft, InspectedReplica,
    InspectedStop, InspectedSubscription, LeaseToken, Message, PublishRefusalReason,
    ShardInspection, ShardKind, ShardOwner, SkipReason, StartPosition, StateChange, StreamRecord,
    SubscriptionCursor, SubscriptionFilter, UnknownRequest,
};
pub use client::record_headers::{RESERVED_HEADER_PREFIX, RecordHeaders};
pub use error::{Error, Result};
