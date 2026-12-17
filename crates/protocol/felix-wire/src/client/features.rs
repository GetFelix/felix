//! Feature bits: optional requests a broker may serve, advertised in `AuthOk`.
//!
//! A *feature* bit is not a frame flag. Frame flags say how a payload is laid
//! out and travel on every frame; these say only that a request exists, and
//! never appear on a frame at all. They are numbered separately for that
//! reason -- sharing the space would have a client offering to receive a frame
//! shape it has no encoder for.
//!
//! A client must not send a featured request to a broker that did not advertise
//! the bit: to a broker without `FEATURE_UNSUPPORTED`, an unrecognised message
//! type is a fatal protocol error, so probing costs the connection. A broker
//! that advertises `FEATURE_UNSUPPORTED` answers one with `unsupported`
//! instead, which is what lets a request added from here on go without a bit
//! of its own.

/// The broker answers `topology`: which brokers a client may connect to.
pub const FEATURE_TOPOLOGY: u32 = 0x0000_0001;

/// The peer understands `NotLeader`.
///
/// Offered by a *client*, and read by the broker, which is the direction that
/// matters here: `NotLeader` travels broker to client, and a client that cannot
/// decode it would lose the connection to a message meant to help it. A broker
/// talking to a client that did not offer this bit answers with an ordinary
/// error instead.
pub const FEATURE_REDIRECT: u32 = 0x0000_0002;

/// The broker understands `CacheDelete`.
///
/// Advertised by a *broker*, because this is a request rather than a response:
/// a client that sent it to a broker predating it would be sending an
/// unrecognised message type, which is fatal to the broker's control loop. A
/// client that does not see this bit reports that the broker cannot delete
/// rather than trying and losing the connection.
pub const FEATURE_CACHE_DELETE: u32 = 0x0000_0004;

/// The broker serves consumer groups: `group_poll`, `group_ack`, `group_nack`.
///
/// Advertised by a *broker*, like `FEATURE_CACHE_DELETE` and for the same
/// reason: these are requests, and sending one to a broker that has no arm for
/// it ends that broker's control loop rather than returning an error.
///
/// A broker with no durable storage never advertises it. A group whose position
/// is lost on restart redelivers everything it had already finished, so there is
/// nothing useful to offer.
pub const FEATURE_CONSUMER_GROUP: u32 = 0x0000_0008;

/// The broker serves the dead-letter requests: `group_dead_letters`,
/// `group_discard`, `group_redrive`.
///
/// A bit of its own rather than folded into `FEATURE_CONSUMER_GROUP`. That bit
/// already means "serves poll, ack and nack" to every broker that advertises
/// it, and a broker built before these requests existed would have no arm for
/// them — which ends its control loop rather than returning an error. A feature
/// bit says one set of requests exists, and widening what an existing bit
/// promises is the one thing that cannot be done safely.
pub const FEATURE_GROUP_DEAD_LETTERS: u32 = 0x0000_0010;

/// The broker answers `stream_shards`: how many shards a stream was placed with.
///
/// A subscription reads one shard, so a client that wants a whole multi-shard
/// stream has to know how many there are. Nothing else on the wire tells it:
/// `topology` names brokers, not streams.
///
/// Advertised by a *broker*, and a separate bit rather than folded into
/// `FEATURE_TOPOLOGY` for the usual reason — that bit already means "names the
/// brokers" to every broker that advertises it, and a broker built before this
/// request existed has no arm for it.
pub const FEATURE_STREAM_SHARDS: u32 = 0x0000_0020;

/// The broker serves `cache_watch`: a subscription to changes for one cache
/// key or key prefix.
///
/// Advertised by a *broker*, like `FEATURE_CACHE_DELETE` and for the same
/// reason: this is a request, and sending it to a broker that has no arm for
/// it ends that broker's control loop rather than returning an error.
///
/// Only a broker whose cache is log-backed advertises it. A watch's contract is
/// built on log offsets — resume, duplicate detection, and the lag signal all
/// name them — and a cache with no log has none to offer.
pub const FEATURE_CACHE_WATCH: u32 = 0x0000_0040;

/// The broker serves *retained* delivery on a `cache_watch`: each matching
/// key's current value first, then live changes.
///
/// A bit of its own rather than folded into `FEATURE_CACHE_WATCH`, for the
/// reason the dead-letter bit is not folded into the consumer-group bit: a bit
/// says which requests exist, and widening what an existing bit promises is
/// the one change that cannot be made safely. A broker built when
/// `FEATURE_CACHE_WATCH` meant live-and-resume only would ignore the unknown
/// `retained` field and serve a live-only watch — the client silently missing
/// exactly the state it joined for.
pub const FEATURE_CACHE_WATCH_RETAINED: u32 = 0x0000_0080;

/// The broker serves counters: `counter_add` and `counter_get`.
///
/// Advertised by a *broker*, like every request-shaped feature: sending either
/// to a broker with no arm for it ends that broker's control loop rather than
/// returning an error.
///
/// Only a broker with durable storage advertises it. A counter is a fold over
/// a log — the sum is rebuilt from the deltas on recovery — and a broker with
/// nowhere to write the log would be offering a sum that any restart resets,
/// which is worse than refusing to count at all.
pub const FEATURE_COUNTERS: u32 = 0x0000_0100;

/// The broker assigns producer ids (`producer_init`) and accepts
/// `publish_idempotent`: a batch carrying a producer id and a sequence number,
/// which it appends once however many times it arrives. A re-send of a batch
/// the broker already holds is acknowledged with the original's outcome rather
/// than appended again, and a refusal comes back as `publish_refused` with a
/// reason a client can act on.
///
/// Both messages exist only under this bit: a client offers the bit in its own
/// features to say it can decode `publish_refused`, and sends the requests
/// only to a broker that advertised it.
pub const FEATURE_IDEMPOTENT_PRODUCER: u32 = 0x0000_0200;

/// The broker answers `cache_shards`: how many shards a cache was placed with.
///
/// A prefix watch reads one shard, so watching a prefix across a multi-shard
/// cache means one watch per shard, and the client has to know how many there
/// are. A bit of its own rather than a field on `stream_shards`: a broker that
/// predates it would ignore the field and answer for a stream of the same name.
pub const FEATURE_CACHE_SHARDS: u32 = 0x0000_0400;

/// The client can read typed error codes: `code`, `retry` and `detail` on
/// `error` and `publish_error`.
///
/// Offered by a *client*, like `FEATURE_REDIRECT`: the fields travel broker to
/// client, and a broker sends them only when this bit was offered, so every
/// other client keeps getting byte-identical frames. Serde would ignore the
/// fields anyway; the bit exists so the frames stay the same, not to avoid a
/// decode failure. A broker advertises it too, so a client knows whether an
/// error without a code means "no code applies" or "this broker predates them".
pub const FEATURE_ERROR_CODES: u32 = 0x0000_0800;

/// The client can read `shard_moved` on an event stream.
///
/// Offered by a *client*, like `FEATURE_REDIRECT`: the message travels broker
/// to client, as the last frame of a subscription or cache watch whose shard
/// this broker stopped serving, and says where to resume. A client that did
/// not offer the bit gets what it always got: the stream ends after the last
/// event, with nothing after it. A broker advertises it too, so a client knows
/// a stream that ends without one did not end because its shard moved.
pub const FEATURE_SHARD_MOVED: u32 = 0x0000_1000;

/// The peer answers a request type it does not know with `unsupported`, and
/// carries on serving the stream, instead of ending the control loop.
///
/// Advertised by a *broker* to say it answers that way; offered by a *client*
/// to say it can decode `unsupported`. A broker only sends `unsupported` to a
/// client that offered the bit: any other client gets what it always got, a
/// closed stream. With both bits set a client may send a request the broker
/// may not know -- including anything in the `extension` area -- and read a
/// typed refusal rather than lose the connection, so a new request no longer
/// needs a feature bit before a client can try it.
pub const FEATURE_UNSUPPORTED: u32 = 0x0000_2000;

/// The client can read `publish_refused` with reason `sequence_reused`.
///
/// Offered by a *client*, like `FEATURE_ERROR_CODES`. A leader keeps a digest
/// of each remembered batch's payloads, and a batch under a remembered
/// sequence whose payloads differ is refused with that reason, for a client
/// that offered the bit. Any other client gets what it always got: the batch
/// is answered as a duplicate of the one held, and not written. A broker
/// advertises the bit too, so a client knows whether a duplicate answer was
/// checked.
pub const FEATURE_SEQUENCE_REUSED: u32 = 0x0000_4000;

/// Acknowledged publishes on a stream are pipelined: the client may have
/// several unanswered, and the broker answers them in the order the stream
/// carried them.
///
/// Offered by a *client*; a broker that grants it answers `publish_window`
/// in `AuthOk`, the most acknowledged publishes that may be unanswered at
/// once: across the whole connection, or on each stream when the broker also
/// advertises `FEATURE_STREAM_PUBLISH_WINDOW`. The broker stops reading
/// publishes while that many are outstanding, so a client that sends more is
/// slowed by flow control rather than refused. Without the
/// bit, answers come in completion order and the request id is the only
/// correlation, as before.
///
/// The order is what an idempotent producer needs to keep several batches in
/// flight: when one fails, every batch behind it on the stream is answered
/// after it, so the producer learns about the failure before it acts on any
/// later answer. With `FEATURE_PUBLISH_ANSWER_ON_COMPLETION` only idempotent
/// publishes keep that order.
pub const FEATURE_PUBLISH_PIPELINE: u32 = 0x0000_8000;

/// The broker serves `commit` and `state_get`: an event and state updates
/// written to one stream shard as one record, and reads of that state.
///
/// Advertised by a *broker*, like `FEATURE_CACHE_DELETE`. Advertised by a
/// broker that implements it even before its fleet enables `atomic_commit`;
/// until then a commit is refused with an error that says so.
pub const FEATURE_ATOMIC_COMMIT: u32 = 0x0001_0000;
/// The broker's `publish_window` is per stream, not per connection.
///
/// Advertised by a *broker*, like `FEATURE_CACHE_DELETE`, alongside
/// `FEATURE_PUBLISH_PIPELINE`. Each pipelining stream then has its own window,
/// so a stream whose publishes are stuck behind a stalled shard holds only its
/// own slots and the connection's other streams keep publishing. Without the
/// bit the window is shared by every stream on the connection, which is what a
/// client must assume of a broker that predates it.
pub const FEATURE_STREAM_PUBLISH_WINDOW: u32 = 0x0002_0000;

/// The broker answers `shard_owners`: which broker owns each shard of a
/// stream or cache.
///
/// Advertised by a *broker*, like `FEATURE_CACHE_SHARDS`. A client learns an
/// owner otherwise only by sending something to the shard and being
/// redirected or forwarded.
pub const FEATURE_SHARD_OWNERS: u32 = 0x0004_0000;

/// The client wants each acknowledged publish answered after its write, with
/// its offset, rather than when it is queued.
///
/// Offered by a *client*, which is the side asking, and advertised by a
/// broker that honours it, which is how the client learns its acks mean what
/// it asked. The same answer a broker gives everyone under
/// `FELIX_ACK_ON_COMMIT=true`, for this connection only. A client offers it
/// only when its application asked: it trades latency for the offset, so
/// clients do not offer every bit they know here, as they do elsewhere.
pub const FEATURE_ACK_ON_COMMIT: u32 = 0x0008_0000;

/// The broker records which member holds each claim when a `group_poll`
/// names its `consumer`, and takes back that member's claims on `reclaim`.
///
/// Advertised by a *broker*, with `FEATURE_CONSUMER_GROUP`. A broker that
/// predates it ignores both fields, so a client checks this before relying on
/// a reclaim.
pub const FEATURE_GROUP_CONSUMER: u32 = 0x0010_0000;

/// The client can read `subscription_lagged` on an event stream.
///
/// Offered by a *client*, like `FEATURE_SHARD_MOVED`. A broker that sees it
/// ends a durable-stream subscription at the first record its queue for that
/// subscriber dropped, with `subscription_lagged` naming that offset, so a
/// subscriber learns it fell behind even when nothing is published after the
/// drop. Any other client keeps the old behaviour: the subscription carries
/// on and the drop shows only as a jump in offsets. A broker advertises the
/// bit too, so a client knows whether to expect it.
pub const FEATURE_SUBSCRIPTION_LAGGED: u32 = 0x0020_0000;

/// The client reads `skipped_before` on a `GroupRecord`.
///
/// Offered by a *client* and advertised by a broker that reports it, which
/// is how the client learns that an absent field means `0` rather than "not
/// reported". A client that did not offer it gets the record without the
/// field, so its frames are byte-identical to the ones it always got.
pub const FEATURE_GROUP_SKIPPED: u32 = 0x0040_0000;

/// The client reads `publisher` on a `GroupRecord`.
///
/// Offered by a *client*, like `FEATURE_GROUP_SKIPPED`, and advertised by a
/// broker that reports it. A client that did not offer it gets records
/// without the field, byte-identical to the ones it always got. The event
/// batch counterpart is the frame flag `FLAG_EVENT_BATCH_PUBLISHER`.
pub const FEATURE_GROUP_PUBLISHER: u32 = 0x0080_0000;

/// The broker serves `group_seek`, `group_describe`, `group_delete` and
/// `group_configure`: creating a group at a chosen position, moving it,
/// reading where it stands, deleting it, and setting how it holds claims.
///
/// Advertised by a *broker*, with `FEATURE_CONSUMER_GROUP`. A bit of its own
/// for the reason the dead-letter bit is: a broker that predates these
/// requests has no arm for them. `group_configure` joined the bit in 0.8,
/// so a 0.7 broker advertises it without serving that request. A 0.8 client
/// never reaches one: it refuses every 0.7 broker at the baseline check,
/// since 0.7.3 lacks `FEATURE_ACK_DURABILITY` and `FEATURE_SUBSCRIBE_END`.
pub const FEATURE_GROUP_ADMIN: u32 = 0x0100_0000;

/// The broker answers `cache_put_if` and `cache_delete_if`, and puts a
/// `version` on a `cache_value` answering a get.
///
/// Advertised by a *broker*: these are requests, and an older broker has no
/// arm for them. A conditional put is a new message rather than a field on
/// `cache_put` because an older broker ignores unknown fields, and would make
/// the write unconditionally and report success. Offered by a *client* too:
/// the version rides `cache_value` only for a client that offered the bit, so
/// any other client's gets are byte-identical to what they were.
pub const FEATURE_CACHE_CONDITIONAL: u32 = 0x0200_0000;

/// Record append times: the broker answers `offset_for_time`, and a group
/// record carries `timestamp_micros`.
///
/// Advertised by a *broker*: `offset_for_time` is a request, and an older
/// broker has no arm for it. Offered by a *client*: the time rides
/// `group_record` only for a client that offered the bit, so any other
/// client's records are byte-identical to what they were. The event batch
/// counterpart is the frame flag `FLAG_EVENT_BATCH_TIMESTAMPS`.
pub const FEATURE_RECORD_TIMESTAMPS: u32 = 0x0400_0000;

/// A consumer controls its own claims: `group_extend` keeps a claim
/// standing, `group_dead_letter` gives up on a record, `delay_ms` on
/// `group_nack` owes a record again only after a delay, `attempts` on
/// `group_nack` hands back only the delivery it names, and `visibility_ms`
/// on `group_poll` sets how long that poll's claims stand.
///
/// Advertised by a *broker*. A client checks it before sending `delay_ms` or
/// `visibility_ms`, not only before the new requests: an older broker ignores
/// an unknown field, so it would nack at once or claim for its own timeout,
/// and say nothing.
pub const FEATURE_GROUP_CLAIM_CONTROL: u32 = 0x0800_0000;

/// The broker answers `publish_if`, and honours `expected_offset` on
/// `commit`: a write made only if the shard's next offset is the one the
/// writer expects, refused otherwise with `publish_refused` naming the tail.
///
/// Advertised by a *broker*. A client checks it before sending
/// `expected_offset` on a commit, not only before `publish_if`: an older
/// broker ignores an unknown field, so it would commit unconditionally and
/// say nothing. For the same reason the conditional publish is a message of
/// its own rather than a field on `publish_batch`.
pub const FEATURE_PUBLISH_CONDITIONAL: u32 = 0x1000_0000;

/// The broker answers `stream_read`: one page of a durable stream shard's
/// committed records, without registering a subscriber.
///
/// Advertised by a *broker*: `stream_read` is a request, and an older broker
/// has no arm for it.
pub const FEATURE_STREAM_READ: u32 = 0x2000_0000;

/// A subscriber sizes its own broker-side queue: `queue_capacity` on
/// `subscribe`, answered by the granted `queue_capacity` on `subscribed`.
///
/// Advertised by a *broker*. An older broker ignores the field and gives the
/// stream's default, so a client checks the bit to know whether to expect the
/// answer. Only the capacity is the subscriber's to choose; what happens when
/// the queue is full stays the stream's policy, so no subscriber can make a
/// publisher wait for it.
pub const FEATURE_SUBSCRIBE_QUEUE: u32 = 0x4000_0000;

/// Every feature bit this version implements.
pub const KNOWN_FEATURES: u32 = FEATURE_TOPOLOGY
    | FEATURE_REDIRECT
    | FEATURE_CACHE_DELETE
    | FEATURE_CONSUMER_GROUP
    | FEATURE_GROUP_DEAD_LETTERS
    | FEATURE_STREAM_SHARDS
    | FEATURE_CACHE_WATCH
    | FEATURE_CACHE_WATCH_RETAINED
    | FEATURE_COUNTERS
    | FEATURE_IDEMPOTENT_PRODUCER
    | FEATURE_CACHE_SHARDS
    | FEATURE_ERROR_CODES
    | FEATURE_SHARD_MOVED
    | FEATURE_UNSUPPORTED
    | FEATURE_SEQUENCE_REUSED
    | FEATURE_PUBLISH_PIPELINE
    | FEATURE_ATOMIC_COMMIT
    | FEATURE_STREAM_PUBLISH_WINDOW
    | FEATURE_SHARD_OWNERS
    | FEATURE_ACK_ON_COMMIT
    | FEATURE_GROUP_CONSUMER
    | FEATURE_SUBSCRIPTION_LAGGED
    | FEATURE_GROUP_SKIPPED
    | FEATURE_GROUP_PUBLISHER
    | FEATURE_GROUP_ADMIN
    | FEATURE_CACHE_CONDITIONAL
    | FEATURE_RECORD_TIMESTAMPS
    | FEATURE_GROUP_CLAIM_CONTROL
    | FEATURE_PUBLISH_CONDITIONAL
    | FEATURE_STREAM_READ
    | FEATURE_SUBSCRIBE_QUEUE;

/// The broker answers `shard_inspect` and `subscriptions_list`: its own view
/// of one shard, and of the subscriptions it serves, for an operator holding
/// `node.view:cluster:*`.
///
/// The first bit of the extended word, so it travels in `server_features_hi`.
/// Advertised by a *broker*, like every request-shaped feature: an older
/// broker has no arm for the request.
pub const FEATURE_INSPECT: u32 = 0x0000_0001;

/// The client can read `stream_deleted` on an event stream.
///
/// An extended bit, in `client_features_hi` / `server_features_hi`. Offered
/// by a *client*, like `FEATURE_SHARD_MOVED`: the message is the last frame
/// of a subscription whose stream was deleted, so the client stops rather
/// than looks for the stream elsewhere. A client that did not offer the bit
/// sees the stream end after its last event, as it always has. A broker
/// advertises it too, so a client knows a stream that ends without one was
/// not ended by a delete.
pub const FEATURE_STREAM_DELETED: u32 = 0x0000_0002;

/// The broker takes `publish_width` and checks keyed publishes against it.
///
/// An extended bit, in `server_features_hi`. Advertised by a *broker*:
/// `publish_width` is a request, and an older broker has no arm for it. A
/// client that sees the bit declares the width it routed each stream's keyed
/// publishes by, and asks it again when the broker refuses one with
/// `stale_width`.
pub const FEATURE_PUBLISH_WIDTH: u32 = 0x0000_0004;

/// The broker honours `shard` on `publish`, `publish_batch`,
/// `publish_idempotent`, `publish_if`, `commit` and `state_get`: the record
/// goes to the shard named instead of the one its key hashes to.
///
/// An extended bit, in `server_features_hi`. Advertised by a *broker*: an
/// older broker ignores the unknown field and routes by the key, so the
/// record lands on some other shard and nothing says so. A client checks the
/// bit before sending the field.
pub const FEATURE_EXPLICIT_SHARD: u32 = 0x0000_0008;

/// The broker answers `trim_before`: hide a durable stream shard's records
/// below an offset, only if the shard's next offset is the one the client
/// expects.
///
/// An extended bit, in both words. Advertised by a *broker*: `trim_before` is
/// a request, and an older broker has no arm for it. A broker that advertises
/// it may still refuse every trim with `feature_not_enabled` until its fleet
/// finalizes `head_trim`. Offered by a *client*, it asks for `trim_headers`
/// on `subscribe_cursor_error`; any other client gets the frame it always
/// got.
pub const FEATURE_HEAD_TRIM: u32 = 0x0000_0010;

/// The broker mints a lease token on a `cache_put_if` that asks for one with
/// `lease_token`.
///
/// An extended bit, in `server_features_hi`. Advertised by a *broker*, and
/// only one configured with a lease token key: an older broker ignores the
/// unknown field and makes the write without minting, which would look like
/// a refusal to mint. A client checks the bit before setting the field.
pub const FEATURE_LEASE_TOKEN: u32 = 0x0000_0020;

/// Plain acknowledged publishes on a pipelining stream are answered as they
/// complete, not in request order.
///
/// An extended bit, in both words. Offered by a *client* together with
/// `FEATURE_PUBLISH_PIPELINE`; a broker that grants a publish window answers
/// it back. Each acknowledged publish still holds its window slot until it is
/// answered, and idempotent publishes are still answered in the order the
/// stream carried them, since a producer must see batch n fail before a
/// sequence gap for batch n+1. Only the answers to other publishes stop
/// waiting, so one stalled shard no longer holds back every shard behind it
/// on the stream. A broker that does not answer the bit keeps request order
/// for every publish.
pub const FEATURE_PUBLISH_ANSWER_ON_COMPLETION: u32 = 0x0000_0040;

/// The broker honours `end` on `subscribe`: a subscription that stops at an
/// offset, ending with `subscription_ended`.
///
/// An extended bit, in `server_features_hi`. Advertised by a *broker*: an
/// older broker ignores the unknown field and runs on into live delivery, so
/// a client checks the bit before sending `end`. Only the broker answers with
/// the new frame, and only to a subscribe that carried `end`, so no other
/// client sees it.
pub const FEATURE_SUBSCRIBE_END: u32 = 0x0000_0080;

/// The broker says what an acknowledged publish to a stream means:
/// `ack_durability` on `stream_shards_view`.
///
/// An extended bit, in both words. Offered by a *client*, which is the side
/// that reads the field: a broker adds it to the view only for a client that
/// offered the bit, so every other client keeps getting byte-identical
/// frames. A broker advertises it too, so a client knows an absent field
/// means "this broker does not say" rather than "no guarantee".
pub const FEATURE_ACK_DURABILITY: u32 = 0x0000_0100;

/// Groups this client creates hold their claims on the shard's leader.
///
/// An extended bit, in both words. Offered by a *client*: a group its first
/// poll or `group_seek` creates on a Raft shard is set to `leader`. A group
/// created by a client that did not offer it is set to `durable`, which is how
/// every group held its claims before the setting existed. A group that
/// already exists keeps its setting whichever client polls it. Advertised by
/// a *broker*, so a client knows its new groups get `leader` there. Not in the
/// baseline: a client that predates leader-held claims must keep durable ones.
pub const FEATURE_LEADER_CLAIMS: u32 = 0x0000_0200;

/// The client can read `subscription_dropped` on an event stream.
///
/// An extended bit, in both words. Offered by a *client*: a broker that sees
/// it ends an in-memory stream subscription at the first record dropped for
/// it, by its queue or by the connection's write queue, with
/// `subscription_dropped` as the last frame. An in-memory stream has no
/// offsets, so the frame names no place to resume. Any other client keeps the
/// old behaviour: the subscription carries on past the drop and nothing says
/// so. Advertised by a *broker*, so a client knows whether a drop will be
/// reported. Not in the baseline: a 0.8 peer predates it.
pub const FEATURE_SUBSCRIPTION_DROPPED: u32 = 0x0000_0400;

/// Every extended feature bit this version implements: bits that travel in
/// `client_features_hi` / `server_features_hi` rather than the first word.
pub const KNOWN_FEATURES_HI: u32 = FEATURE_INSPECT
    | FEATURE_STREAM_DELETED
    | FEATURE_PUBLISH_WIDTH
    | FEATURE_EXPLICIT_SHARD
    | FEATURE_HEAD_TRIM
    | FEATURE_LEASE_TOKEN
    | FEATURE_PUBLISH_ANSWER_ON_COMPLETION
    | FEATURE_SUBSCRIBE_END
    | FEATURE_ACK_DURABILITY
    | FEATURE_LEADER_CLAIMS
    | FEATURE_SUBSCRIPTION_DROPPED;

/// The peer reads the other side's extended feature word.
///
/// The last bit of the first word, and the only way a peer learns that the
/// `_hi` words exist: an old decoder ignores a field it does not know, so
/// sending one costs nothing, but a peer that sends `server_features_hi` to a
/// client that never asked changes that client's frame for nothing.
///
/// Set only through [`offer_features`] and [`answer_features`], which set it
/// when there is an extended word to send. It is not in `KNOWN_FEATURES`, so a
/// peer that knows no extended feature sends the frame it always did.
pub const FEATURE_EXTENDED: u32 = 0x8000_0000;

/// True if `features` advertises `feature`.
///
/// Works the same on the extended word: pass the `_hi` word and a bit from
/// `KNOWN_FEATURES_HI`.
pub fn supports_feature(features: u32, feature: u32) -> bool {
    features & feature == feature
}

/// What a client puts in `client_features` and `client_features_hi` to offer
/// `features` and the extended `features_hi`.
///
/// The extended word and its marker are sent only when there is something in
/// it, so a client that knows no extended feature sends the frame it always
/// did.
pub fn offer_features(features: u32, features_hi: u32) -> (u32, Option<u32>) {
    match features_hi {
        0 => (features, None),
        hi => (features | FEATURE_EXTENDED, Some(hi)),
    }
}

/// What a broker puts in `server_features` and `server_features_hi`, given
/// what it serves and the `client_features` the client offered.
///
/// The extended word goes only to a client that set `FEATURE_EXTENDED`. Any
/// other client could not read it, and gets the frame it always got.
pub fn answer_features(features: u32, features_hi: u32, peer_features: u32) -> (u32, Option<u32>) {
    if supports_feature(peer_features, FEATURE_EXTENDED) {
        offer_features(features, features_hi)
    } else {
        (features & !FEATURE_EXTENDED, None)
    }
}

/// The extended word a peer sent, read alongside its first word.
///
/// Counted only when the first word carries `FEATURE_EXTENDED`; absent means
/// none, as it does for the first word.
pub fn peer_features_hi(features: u32, features_hi: Option<u32>) -> u32 {
    if supports_feature(features, FEATURE_EXTENDED) {
        features_hi.unwrap_or(0)
    } else {
        0
    }
}

#[cfg(test)]
mod tests;
