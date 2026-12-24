//! The Rust client: how an application publishes, subscribes, and reads a
//! cache.
//!
//! **Start at [`Client`].** It takes one or more broker addresses, routes each
//! request to the broker that owns the shard, and rebuilds its connections
//! when a broker fails: [`Client::publish`] and
//! [`Client::publish_batch`] to publish, [`Client::subscribe`] for a subscription, and the cache and counter
//! calls directly on it. Beyond that:
//!
//! - [`Connection`] is one connection to one broker. It is the building block
//!   under [`Client`], for tools that address a single named broker. It does
//!   not reconnect, and a publish to a broker that does not lead the shard is
//!   forwarded at a throughput cost.
//! - [`ShardedSubscription`] follows every shard of a stream at once and
//!   reports per-shard offsets, since one number cannot describe where a
//!   sharded consumer got to.
//! - [`IdempotentProducer`] re-sends across a reconnection without
//!   duplicating.
//!
//! # The rule that shapes this crate
//!
//! This is a latency-oriented client, not a general-purpose "do anything
//! concurrently" QUIC client. Quinn's `SendStream` is effectively a
//! single-writer resource: concurrent writes from several tasks are
//! serialized by a mutex inside Quinn, which is a performance cliff under
//! load. So every stream here has one writer loop, fed through a bounded
//! queue, and parallelism comes from *more* connections or *more* streams —
//! never from writing to one stream from two tasks. The docs of the modules
//! that own each kind of stream say how they hold to that.
//!
//! The frame codec and message types are `felix-wire`; the QUIC layer is
//! `felix-transport`. This crate is the application-facing shape over both.
//!
//! # Where things live
//!
//! - `client`: [`Connection`] itself, one file per area of its API.
//! - `connection`: where pooled connections go, stream authentication, and
//!   the router that hands server-opened event streams to subscriptions.
//! - `publish`: [`Publisher`], its writer tasks, admission, acks, and
//!   [`IdempotentProducer`].
//! - `subscribe`: [`Subscription`] and the pipeline that feeds it.
//! - `cache`: the cache workers and [`CacheWatch`].
//! - `cluster`: [`Client`] and the sharded views built on it.
//! - `config`: [`ClientConfig`], its defaults, and the env and YAML overrides.
//! - `tls`: [`quic_client_config`], the QUIC TLS setup, whether it offers
//!   the `felix/1` ALPN, and a client certificate ([`ClientIdentity`]).
//! - `telemetry` and [`timings`]: counters and sampled timings, mostly
//!   compiled out unless the `telemetry` feature is on.

// First, and `#[macro_use]`: the `t_*` metric macros are textually scoped, and
// importing them by path would leave the import unused in whichever build
// compiles their call sites out.
#[macro_use]
mod telemetry;

mod answer;
mod auth;
mod cache;
mod client;
mod cluster;
mod commit;
mod config;
mod connection;
mod error;
mod frame_io;
mod once;
mod publish;
mod subscribe;
#[cfg(test)]
mod test_support;
mod tls;
mod trim;

pub mod timings;

pub use auth::{FETCH_TIMEOUT, RefreshingToken, TokenFuture, TokenProvider};
pub use cache::{
    CacheChange, CacheConditionResult, CacheWatch, CacheWatchFilter, CacheWatchItem, LeaseToken,
    LeaseWrite, VersionedValue,
};
pub use client::{
    ConditionalWrite, Connection, GroupInfo, GroupMember, GroupPollOptions, GroupPosition,
    StreamPage, SubscriptionsPage,
};
pub use cluster::{
    BatchReport, Client, ClusterCacheWatch, ClusterSubscription, FailedShard, Missed,
    ReconnectPolicy, Seed, ShardError, ShardEvent, ShardOffsets, ShardPublish, ShardedCacheWatch,
    ShardedCacheWatchItem, ShardedGroup, ShardedGroupRecord, ShardedSubscription,
};
pub use commit::{CommitError, CommitOp, CommitReceipt, StateValue};
pub use config::{ClientConfig, ClientSubQueuePolicy};
pub use error::{
    AckLost, AuthError, AuthErrorKind, BrokerError, NotLeaderError, PublishRefused,
    RecordHeadersError, SubscribeCursorError, SubscriptionDropped, SubscriptionLagged,
    SubscriptionLost, outcome_unknown,
};
pub use publish::{Handed, IdempotentProducer, PublishSharding, Publisher};
pub use subscribe::{Event, ShardMoved, Subscription};
pub use telemetry::{
    FrameCountersSnapshot, frame_counters_snapshot, publishes_forwarded, reset_frame_counters,
};
pub use tls::{
    ClientIdentity, quic_client_config, quic_client_config_with_identity, root_store_from_pem_file,
};
pub use trim::ConditionalTrim;

pub use felix_wire::routing::ShardRouting;
pub use felix_wire::{
    AckCopies, AckDurability, AckFsync, AckMode, AckPoint, BrokerEndpoint, CacheCondition,
    CursorErrorReason, ErrorCode, ErrorDetail, GroupClaims, GroupRecord, InspectedAssignment,
    InspectedFence, InspectedLease, InspectedRaft, InspectedReplica, InspectedSubscription,
    PublishRefusalReason, RecordHeaders, RetryClass, ShardInspection, ShardKind, ShardOwner,
    SkipReason, StartPosition, StreamRecord, SubscriptionCursor, SubscriptionFilter,
};
