# Felix Wire Protocol (v1)

This document defines the language-neutral wire format for Felix. It is the
source of truth for all client implementations.

> Brokers speak a separate protocol to each other, with its own magic, version
> and message kinds. See [the broker-internal forwarding protocol](internal-protocol.md).

## Goals
- Stable, versioned envelope
- Minimal message set for v1
- No Rust-specific semantics
- Simple framing over QUIC (and future TCP+TLS)

## Transport
- QUIC over TLS 1.3 (IETF QUIC)
- Client-opened bidirectional streams carry request/response traffic: `auth`,
  publishes, cache and counter operations, group polls, and subscribe setup.
  Each stream authenticates on its own with `auth` before any other request.
- Broker-opened unidirectional streams carry events. The broker opens one per
  subscription (and per cache watch), starting with `event_stream_hello`.
- A client MAY also open a unidirectional stream for publish-only traffic. It
  must begin with `auth`, may carry only publishes, and the broker never replies
  on it; anything else closes the stream.
- Browsers cannot open QUIC connections to the broker. They reach it through a
  WebSocket gateway such as [felix-gateway](https://github.com/GetFelix/felix-gateway), which
  holds the Felix connection and a token narrowed to what the browser may use.

Before authentication. Every client stream starts with an `auth`, and until that
succeeds the broker limits what the stream may cost it:

- A frame on an unauthenticated stream may carry at most `preauth_max_frame_bytes`
  (64 KiB by default) of payload. A larger `length` ends the stream on the header
  alone.
- A connection that has authenticated no stream within `auth_timeout_ms`
  (10 s by default) is closed with QUIC application error code `1` and reason
  `authentication timeout`. A client that dials a connection it may not use for a
  while should authenticate a stream on it straight away.
- Connections past `max_client_connections` are refused during the QUIC
  handshake (`CONNECTION_REFUSED`).

- A connection with a client certificate is closed at the certificate's
  `notAfter` with QUIC application error code `2` and reason `credential
  expired`. Each stream authenticated on it has already ended with `revoked` by
  then, as has any stream whose token reached its `exp` (see "When a credential
  expires" in [docs/auth.md](auth.md)). Reconnect with a renewed certificate.

Client connection close codes: `0` broker shutting down, `1` authentication
timeout, `2` client certificate expired.

## Frame Envelope
All messages are sent in a fixed header + payload frame.

```
 0                   1                   2                   3
 0 1 2 3 4 5 6 7 8 9 0 1 2 3 4 5 6 7 8 9 0 1 2 3 4 5 6 7 8 9 0 1
+---------------------------------------------------------------+
|                          magic (u32)                          |
+-------------------------------+-------------------------------+
|         version (u16)         |          flags (u16)          |
+-------------------------------+-------------------------------+
|                          length (u32)                         |
+---------------------------------------------------------------+
```

Each row above is 32 bits, so the 12-byte header occupies three rows.

| Offset | Size | Field | Type | Value |
| --- | --- | --- | --- | --- |
| 0 | 4 | `magic` | u32 | `0x464C5831` (`"FLX1"`) |
| 4 | 2 | `version` | u16 | `1` |
| 6 | 2 | `flags` | u16 | Bit field; see below |
| 8 | 4 | `length` | u32 | Payload length in bytes |

Field definitions:
- `magic` (u32, big-endian): `0x464C5831` ("FLX1")
- `version` (u16, big-endian): `1`
- `flags` (u16, big-endian): selects the payload layout. `0` means the payload is
  a JSON-encoded `Message`. Defined bits:

  | Bit | Name | Meaning |
  | --- | --- | --- |
  | `0x0001` | `BINARY_PUBLISH_BATCH` | Payload is a binary publish batch |
  | `0x0002` | `BINARY_EVENT_BATCH` | Payload is a binary event batch (legacy, per-subscriber) |
  | `0x0004` | `BINARY_EVENT_BATCH_SHARED` | Payload is a shared binary event batch |
  | `0x0008` | `BINARY_PUBLISH_ACKED` | Modifier on `0x0001`: the batch carries a `request_id` prefix and is owed an ack |
  | `0x0010` | `BINARY_PUBLISH_ACK` | Payload is a binary publish acknowledgement (broker → client) |
  | `0x0020` | `EVENT_BATCH_OFFSETS` | Modifier on `0x0002` or `0x0004`: the batch carries a `base_offset` |
  | `0x0040` | `BINARY_PUBLISH_KEYED` | Modifier on `0x0001`: the batch carries a routing key prefix |
  | `0x0080` | `BINARY_PUBLISH_ACK_OWNER` | Modifier on `0x0010`: the batch was forwarded, and the ack names the shard's owner |
  | `0x0100` | `BINARY_PUBLISH_IDEMPOTENT` | Modifier on `0x0008`: the batch carries an idempotent producer's id and sequence |
  | `0x0200` | `BINARY_PUBLISH_ACK_CODE` | Modifier on `0x0010`: a failed ack carries an error code and retry class |
  | `0x0400` | `BINARY_PUBLISH_ACK_DETAIL` | Modifier on `0x0200`: the code is followed by the error's `detail` (reason, suggested wait) |
  | `0x0800` | `EVENT_BATCH_SKIPPED` | Modifier on `0x0020`: the batch also carries a `skipped_before` count of offsets before it that hold no event, and a `skip_reason`. A cache watch's `cache_event` carries the same two fields only to a client that offered it |
  | `0x1000` | `BINARY_PUBLISH_ACK_OFFSET` | Modifier on `0x0010`: a successful ack ends with the offset of the batch's first record. Offered by a client, it also lets `publish_ok` carry `offset` |
  | `0x2000` | `EVENT_BATCH_PUBLISHER` | Modifier on `0x0002` or `0x0004`: the batch carries the principal that published its events. See [Event batch publisher](#event-batch-publisher) |
  | `0x4000` | `EVENT_BATCH_TIMESTAMPS` | Modifier on `0x0002` or `0x0004`: each event is preceded by its record's append time. See [Event batch timestamps](#event-batch-timestamps) |
  | `0x8000` | `EXTENDED` | Modifier on `0x0001`, `0x0002` or `0x0004`: the payload starts with a `u32` extension word. See [Extended frames and record headers](#extended-frames-and-record-headers). Alone, it marks a [binary operation](#binary-operations), which nothing serves yet |

  Because these bits change how the payload is parsed, a receiver MUST reject a
  frame carrying any bit it does not recognise rather than masking it off (see
  Future Compatibility). `0x8000` is the last free bit, so a layout change after
  it goes in the extension word instead.
- `length` (u32, big-endian): payload length in bytes

Payload:
- With `flags = 0`, the payload is a UTF-8 JSON object encoding a `Message` (see below).
  The binary layouts selected by the flag bits are described in their own sections.
- Encoders MUST NOT exceed `u32::MAX` bytes.

## Message Types (v1)
Message schemas below are the JSON objects carried in a `flags = 0` frame. Byte
fields such as `payload` are base64 strings.

### Publish and PublishBatch (retired)

There is no JSON `publish` or `publish_batch` message. Every publish is a binary
batch frame: plain, keyed, acknowledged or idempotent (see
[Binary PublishBatch](#binary-publishbatch),
[Binary keyed PublishBatch](#binary-keyed-publishbatch),
[Binary acked PublishBatch](#binary-acked-publishbatch) and
[Binary idempotent PublishBatch](#binary-idempotent-publishbatch)).

A broker that receives a JSON `publish` or `publish_batch` answers
`unsupported`, naming the `request_type` and `request_id`, and keeps the stream
open. Every client that offers `FEATURE_UNSUPPORTED`, which is every 0.8 client,
gets that answer.

`publish_idempotent`, `publish_if` and `commit` are still JSON messages. A
binary batch names its shard with `EXT_PUBLISH_SHARD`. See
[Named shards](#named-shards).

### ProducerInit
```
{ "type": "producer_init", "request_id": <u64> }
```
Asks the broker for a producer id. Only sent to a broker that advertised
`FEATURE_IDEMPOTENT_PRODUCER`; see [idempotent producers](#idempotent-producers).

### ProducerInitOk (server -> client)
```
{ "type": "producer_init_ok", "request_id": <u64>, "producer_id": <u64> }
```

### PublishIdempotent
```
{ "type": "publish_idempotent", "tenant_id": "<string>", "namespace": "<string>", "stream": "<string>", "payloads": ["<base64>", ...], "key": "<base64, optional>", "shard": <u32, optional>, "request_id": <u64>, "producer_id": <u64>, "sequence": <u64> }
```
A batch the broker appends once however many times it arrives. Always
acknowledged, with `publish_ok` or `publish_refused`. `sequence` counts this
producer's batches on the shard from zero, one per batch whatever its size.
With `shard`, that is the named shard's count.

### PublishIf
```
{ "type": "publish_if", "tenant_id": "<string>", "namespace": "<string>", "stream": "<string>", "payloads": ["<base64>", ...], "key": "<base64, optional>", "shard": <u32, optional>, "expected_offset": <u64>, "request_id": <u64> }
```
A batch appended only if it would start at exactly `expected_offset`, the next
offset of the shard `key` routes to (shard 0 without a key), or of `shard` when
it names one. The check is made
where the broker assigns offsets, under the same lock, so of two `publish_if`
expecting the same offset exactly one is written. Answered with `publish_ok`
carrying the batch's first offset once it is durable (on a majority for a
`Quorum` stream), or `publish_refused` with `offset_mismatch` and nothing
written. Always acknowledged.

A refused batch consumes no offset and holds up no later publish. The tail is
the raw log tail, so it counts the generation-start record a new leader
writes: after a failover a writer's expected offset is stale even with no
rival, and the refusal tells it where to resume. An empty batch and a stream
with no log are refused with `error` (`invalid_request`).

On a stream shard that runs on Raft (`docs/per-shard-raft.md`, "Conditional
publishes") two things differ. A batch of several records is taken once
the cluster finalizes `raft_batch_entries`, as every new 0.8 cluster does, and
refused with `error` (`invalid_request`) until then. A batch is one entry: it
is written whole or not at all, and readers never see part of it. And every answer waits for a
commit, whatever the stream's consistency level: `publish_ok` for the
record's own entry, `offset_mismatch` for the entry the shard's log ended at
when the leader refused the publish. A refusal appends nothing and consumes
no offset, as on a single broker. If the leader loses its term or the
deadline passes before that entry commits, the answer is `shard_unavailable`,
and nothing was written.

Not forwarded: a broker that does not lead the shard answers `not_leader` to a
client that offered `FEATURE_REDIRECT`, as it does for `commit`. Sent on its
own bidirectional stream, outside the publish pipeline, and only to a broker
that advertised `FEATURE_PUBLISH_CONDITIONAL`. It is a message of its own
rather than a field on `publish_batch` because an older broker ignores unknown
fields and would append unconditionally.

An answer lost in transit cannot be retried blindly: the retry is refused by
the write it repeats. The writer reads the shard at `expected_offset` to learn
whether its batch landed. See [Conditional writes](semantics.md#conditional-writes).

### PublishRefused (server -> client)
```
{ "type": "publish_refused", "request_id": <u64>, "reason": <reason>, "message": "<string>" }
```
Where `reason` is one of `{"sequence_gap": {"expected": <u64>}}`,
`"unknown_producer"`, `"sequence_expired"`, `"sequence_reused"`,
`{"offset_mismatch": {"tail": <u64>}}`, or
`{"not_leader": {"node_id": "<string>", "addr": "<host:port, optional>"}}`.
Sent in answer to a `publish_idempotent`, a `publish_if`, a `commit` that
carried `expected_offset`, or a `trim_before`. `"sequence_reused"` goes only to
a client that offered `FEATURE_SEQUENCE_REUSED`, and `offset_mismatch` only in
answer to a conditional write or a trim. `tail` is the shard's next offset as
the broker checked it.

### TrimBefore
```
{ "type": "trim_before", "tenant_id": "<string>", "namespace": "<string>", "stream": "<string>", "shard": <u32>, "before": <u64>, "expected_offset": <u64>, "headers": "<base64, optional>", "request_id": <u64> }
```
Hides a durable stream shard's records below `before`, only if the shard's
next offset is exactly `expected_offset`. The trim is a record of its own,
written at `expected_offset` with the same lock and tail check as
`publish_if`, so of a trim and a write expecting the same tail exactly one
lands. `before` may be at most `expected_offset`. `expected_offset` is
required: there is no unconditional trim. `headers` are kept with the trim and
handed back as `trim_headers` to a reader refused below the floor it set, so
a writer fenced by a newer trim can tell who trimmed past it.

Answered with `trim_ok` once the trim is committed (on a `Quorum` stream,
once the committed mark passes it), after which no read is served below the
floor. On a shard that runs on Raft a follower first applies a read index
asked of the leader, so it holds every answered trim, and refuses the read
as retryable when it cannot; until the fleet finalizes `raft_follower_read`
it redirects such a subscribe to the leader instead. A leader confirms by
a read-index round that it still leads before any read but a tail
subscribe, so a leader cut off from a successor that trimmed refuses the
read as retryable. A trim with `before` at or below the current floor writes nothing and
answers with the floor, but only when its tail matches: a stale no-op is
refused like any other trim. Refusals:

- The tail is not `expected_offset`: `publish_refused` with `offset_mismatch`
  and the tail. Nothing was written and no offset was consumed.
- `before` past `expected_offset`: `invalid_request`, `detail.reason` =
  `trim_past_tail`.
- An in-memory stream: `invalid_request`, `detail.reason` = `not_durable`.
- A stream holding atomic commits: `stream_has_commits`. A commit's state
  lives in its record, which a trim would remove. The refusal is permanent
  once a commit has landed. A commit still in flight gets the same answer,
  since it may land. If it does not, and no other commit has, the trim can be
  tried again once that commit is answered.
- The fleet has not finalized `head_trim`: `feature_not_enabled`,
  `detail.reason` = `head_trim`. A lone broker allows trims from the start.
  On a shard that runs on Raft the fleet must also have finalized
  `raft_head_trim`; until then the refusal is the same, `detail.reason`
  = `head_trim`, and the message names `raft_head_trim`.
- On a shard that runs on Raft, a tail that moved after the broker checked
  it is found when the trim is appended, which the leader refuses with
  nothing written. The answer is `offset_mismatch` with the shard's tail.
- No `stream.trim` (or `stream.manage`) on the stream: `forbidden`. The stream
  stays open.
- The broker stopped waiting for the trim to commit (30 s): `unacknowledged`
  with `outcome_unknown` and `detail.reason` = `trim_timed_out`, on a shard
  that runs on Raft too.

The refusals that are not `publish_refused` are `publish_error` frames
carrying the request's `request_id`. Not forwarded: a broker that does not
lead the shard answers `not_leader` to a client that offered
`FEATURE_REDIRECT`, and `not_leader` as an error code otherwise. Sent on its own
bidirectional stream, and only to a broker that advertised
`FEATURE_HEAD_TRIM`.

A trim whose answer was lost, or that timed out, may have landed. On a Raft
shard past the offset-rule marker the trim takes no offset, so a retry with
the same `expected_offset` finds its floor in force and is answered with
`trim_ok` without an `offset`. Before the marker the trim took that offset,
and the retry is refused with `offset_mismatch`. Either way the writer can
read the shard to learn whether it landed: below `before` is `too_old` once
it did. On a `Leader` stream an
acknowledged trim can be lost at a failover, like any record there; on a
`Quorum` stream it cannot. Every later reader, including `earliest`, starts at
the floor. See
[Conditional head trim](durable-storage.md#conditional-head-trim).

### TrimOk (server -> client)
```
{ "type": "trim_ok", "request_id": <u64>, "offset": <u64, optional>, "oldest": <u64> }
```
`offset` is the offset the trim was written at, `expected_offset`. Past the
offset-rule marker the trim takes no offset and the shard's next offset is
still `offset`; before it the trim took that offset and the next is
`offset + 1`. It is absent for a no-op, which wrote nothing. `oldest` is where
reads of the shard start now: at least `before`.

### Subscribe
```
{ "type": "subscribe", "tenant_id": "<string>", "namespace": "<string>", "stream": "<string>", "start": <"latest"|"earliest"|{"offset": <number>}> }
```

`start` is optional. Omitting it means `latest`, which is what every client sent
before the field existed, so an old client and a new broker exchange exactly the
frames they always did.

- `latest`: deliver only what is published from now on.
- `earliest`: the oldest record still retained. Deliberately not "offset 0":
  for a stream whose head has been trimmed, offset 0 is gone, and `earliest`
  means "as far back as you can" rather than an error.
- `{"offset": n}`: resume at exactly offset `n`, the first record the client has
  *not* seen. A client that checkpoints the offset it last handled resumes at
  that offset plus one.

Requesting an offset the broker cannot serve returns `subscribe_cursor_error`
rather than a silent restart at the tail:

```
{ "type": "subscribe_cursor_error", "reason": "<too_old|in_future>", "requested": <number>, "available": <number>, "trim_headers": "<base64, optional>" }
```

`too_old` means retention has discarded the offset, or a head trim hid it, and
`available` is the oldest still readable. Below a head trim's floor,
`trim_headers` carries the headers of the trim that set it (see
[TrimBefore](#trimbefore)). It is sent only to a client that offered
`FEATURE_HEAD_TRIM`; any other client gets the frame it always got. `in_future` means the offset is past the end of the stream and
`available` is the current tail. The two have opposite remedies, which is why
they are distinguishable in code rather than only in prose.

The `shard` field selects which shard of the stream to read, defaulting to 0. A
subscription reads **one** shard, so consuming a whole multi-shard stream means
one subscription per shard; `stream_shards` says how many there are.

`queue_capacity` (optional, `u32`) asks for this subscriber's broker-side queue
to hold that many envelopes instead of the stream's default. An envelope is one
published batch, not one record. The broker clamps it to
`1..=FELIX_SUBSCRIBER_QUEUE_CAPACITY_MAX` and answers with the granted value
on `subscribed`. A client sends it only to a broker that advertised
`FEATURE_SUBSCRIBE_QUEUE`, since an older broker ignores the field. There is
no matching field for the overflow policy: under `block` a subscriber's full
queue makes every publisher on the shard wait, so it stays an operator setting
for the stream. `DropNew` still drops, but every durable-stream subscription
ends with `subscription_lagged` at its first dropped batch, so a reader resumes
from the log instead of continuing past a gap. An in-memory subscription ends
with [`subscription_dropped`](#subscriptiondropped-server---client) instead,
for a client that offered `FEATURE_SUBSCRIPTION_DROPPED`.

`end` (optional, `u64`) bounds the subscription: it delivers `[start, end)` of a
durable stream shard and then ends with [`subscription_ended`](#subscriptionended-server---client).
It needs a durable stream, and is refused with
`invalid_request` otherwise. An `end` at or below where the history ends (`live_offset`) is read from
history alone and never joins fanout; one above it replays up to the tail, then
follows live delivery and cuts the batch that crosses `end`. A bounded
subscription ends at its first queue drop with `subscription_lagged`, like
every durable-stream subscription, because a hole below `end` would break what it asked for. A client sends `end` only to a broker
that advertised `FEATURE_SUBSCRIBE_END`: an older broker ignores the field and
would run on into live delivery. `end` should be one past the offset of a record
(for example a `live_offset` or a page's `next_offset`); an `end` that falls on
offsets holding no event, such as a trailing generation-start record, is not
reached until a later record is published.

### Subscribed (server -> client)
```
{ "type": "subscribed", "subscription_id": <number>,
  "start_offset": <u64>?, "live_offset": <u64>?, "queue_capacity": <u32>? }
```

`queue_capacity` is the capacity the broker granted, present only when the
subscribe asked for one, so a subscribe without it gets the frame it always
did.

Confirms a subscription and carries the id the broker assigned it. The same id
opens the event stream that carries its deliveries:

```
{ "type": "event_stream_hello", "subscription_id": <number> }
```

which is the first message on the unidirectional stream the broker opens back,
and is how a client matches an event stream to the subscription that asked for
it.

`start_offset` is where the subscription starts: no event below it is
delivered. `live_offset` is the stream's tail when the subscriber was
registered: anything below it was already in the stream, anything from it on
was written after, and nothing falls between. It leaves out generation-start
records the log ends with (they hold an offset but never an event, so a reader
waiting for the raw tail would wait forever), but is never below
`start_offset`. On a Raft shard the tail is the committed tail: an entry the
leader holds but has not committed yet reaches the subscriber live once it
commits, so it counts as written after.

For `latest` the two are equal, and both stop short of those trailing records:
on a log that holds events `0` and `1` and then two generation starts, `latest`
answers `start_offset: 2, live_offset: 2`, not `4`. So a client that joins at
`latest` and reads history up to `live_offset - 1` is caught up once it has
offset `1`. The first live event, at `4` with `skipped_before: 2`, counts no
drop for a client that negotiated `FLAG_EVENT_BATCH_SKIPPED`. A client without
it reads the two generation starts as two dropped events, at the join as it
does mid-stream (see [Offsets that hold no event](#offsets-that-hold-no-event)).
A log of nothing but a generation start answers `0, 0`: there is nothing to
catch up on. Brokers before 0.6.1 answered `latest` with the raw tail, which
counts those records. Both are sent on a durable stream to a client
that negotiated `FLAG_EVENT_BATCH_OFFSETS`, and from such a client a subscribe
with no `start` is `latest`, so it reports them too. To any other client the
frame is unchanged.

Because it is `latest`, such a plain subscribe can be refused the way an
explicit `latest` is. On a `Quorum` shard whose readable bound is still
settling after a promotion it is `shard_unavailable` with reason `not_ready`,
and on one that refuses reads it is `fenced`; both are retryable. A client
that sent no offsets flag still takes the tail-only path and is never refused
this way.

A `ClusterSubscription` that loses its connection resubscribes from an exact
offset: the one after the last event it delivered, or, if it delivered
nothing yet, the `start_offset` this frame reported. So an idle plain
subscription resumes without a gap too. It can then fail with a cursor error
(`too_old`) if retention removed that offset while it was disconnected.

### Event (server -> client)
```
{ "type": "event", "tenant_id": "<string>", "namespace": "<string>", "stream": "<string>", "payload": "<base64>", "offset": <number|absent> }
```

`offset` is present for durable streams and absent for in-memory ones, which
have no durable position to checkpoint against.

### ShardMoved (server -> client)
```
{ "type": "shard_moved", "subscription_id": <u64>, "resume_from": <u64|absent>, "node_id": "<string|absent>", "addr": "<string|absent>", "generation": <u64> }
```

The last frame on the event stream of a subscription or cache watch whose shard
this broker stopped serving, because the shard moved. Everything already queued
for the reader is delivered first; the broker finishes the stream after this.
Sent only to a client that offered `FEATURE_SHARD_MOVED`: any other client sees
the stream end after its last event, byte for byte as before. See
[Shard moves](#shard-moves).

`node_id` and `addr` are absent when the broker does not know who serves the
shard now. A Raft member that lost its leader ends its cache watches this way,
with `resume_from` set to the first change it did not offer; a client that did
not offer the feature gets `cache_watch_lagged` at the same offset instead.
The client then reopens the watch at `resume_from` on any member that serves
the shard.

### StreamDeleted (server -> client)
```
{ "type": "stream_deleted", "subscription_id": <u64> }
```

The last frame on the event stream of a subscription whose stream was deleted.
Everything already queued for the subscriber is delivered first; the broker
finishes the stream after this. There is nowhere to resume, which is why this
is not a `shard_moved`: a client following that would go looking for a stream
that no longer exists. Sent only to a client that offered
`FEATURE_STREAM_DELETED` in its extended word: any other client sees the stream
end after its last event, as before. A subscribe that resolved the stream just
before the delete, and registers just after it, gets an event stream that ends
at once the same way.

### Error on an event stream (server -> client)

An `error` frame, as on a control stream, can be the last frame on the event
stream of a subscription or cache watch. The broker sends one when the
credential the subscription or watch was opened with is revoked (code
`revoked`, see [Error codes](#error-codes)) and finishes the stream after it.
No feature bit gates the frame itself: a client that
does not expect it on an event stream reads it as an unexpected frame, which
still ends the subscription with an error rather than as a clean close.

### SubscriptionEnded (server -> client)
```
{ "type": "subscription_ended", "subscription_id": <u64>, "end": <u64> }
```

The last frame on the event stream of a subscription that reached the `end` it
asked for. The broker finishes the stream after it. Every record below `end` was
delivered, or holds no event (a skip the event batches already report). It is
sent only in answer to a `subscribe` that carried `end`, so no other client
sees it. A stream that closes without it did not reach `end`. A subscription
that lost records on the way ends with `subscription_lagged` instead, even when
the broker had read up to `end`.

### SubscriptionLagged (server -> client)
```
{ "type": "subscription_lagged", "subscription_id": <u64>, "resume_from": <u64> }
```

The last frame on the event stream of a durable-stream subscription that had
records dropped, either by its queue on the broker or by the connection
writer's queue for it. `resume_from` is the lowest offset either dropped, or
where a resumed subscription's catch-up ended when the drops before that were
filled from disk. Nothing at or above it was sent: once the writer drops a
frame, it drops every later one for that subscription too, and sends this frame
in place of whatever would have ended the stream, `subscription_ended`
included. A client can resume
from `resume_from`, or after the last event it received, which is never past
it; felix-client's `ClusterSubscription` and `ShardedSubscription` do the
latter. The broker sends it as
soon as the events queued before the drop are written, not when the next
publish arrives, and finishes the stream after it.

Every durable-stream subscription ends this way at its first dropped batch:
both `FEATURE_SUBSCRIPTION_LAGGED` and `FLAG_EVENT_BATCH_OFFSETS` are in the
baseline, so every client reads it. `DropNew` still drops, but a client can no
longer keep going and see the drop as a jump in offsets. When the shard also
moved, this frame is sent rather than `shard_moved`, since resuming where the
move says would skip the dropped records. An in-memory stream has no offsets,
so its subscriptions end with `subscription_dropped` instead.

### SubscriptionDropped (server -> client)
```
{ "type": "subscription_dropped", "subscription_id": <u64> }
```

The last frame on the event stream of an in-memory stream subscription that
had records dropped, by its queue on the broker or by the connection writer's
queue for it. Everything queued before the first drop is delivered first, and
nothing published after it is, even when the queue had room again by then.
The broker finishes the stream after it, as soon as the events before the
drop are written.

There is no `resume_from`: an in-memory stream has no offsets and no log to
read the dropped records back from. A client that kept state from the stream
knows that state is incomplete and rebuilds it from its source of record
before subscribing again; a client that only wants recent values subscribes
again. When the shard also moved, this frame is sent rather than
`shard_moved`, since following the move would carry on as if nothing were
missing. felix-client returns it as the `SubscriptionDropped` error from
`Subscription` and `ClusterSubscription`; a `ShardedSubscription` reports the
shard as lost and resubscribes at the tail. felix-client also ends an
in-memory subscription this way when its own queue drops an event.

Sent only to a client that offered `FEATURE_SUBSCRIPTION_DROPPED` in its
extended word. Any other client keeps its subscription, and the drop goes
unseen, as before. The Python, TypeScript, C and C# clients are built on
felix-client, so they offer the bit too and raise their generic error with
the same message. Why in-memory streams end rather than resume is in
[the state synchronization design](state-sync-design.md).

### CachePut
```
{ "type": "cache_put", "key": "<string>", "value": "<base64>", "ttl_ms": <number|null> }
```

### CacheGet
```
{ "type": "cache_get", "key": "<string>" }
```

### GroupPoll
```
{ "type": "group_poll", "tenant_id": "<string>", "namespace": "<string>",
  "stream": "<string>", "shard": <number>, "group": "<string>",
  "max_records": <number>, "wait_ms": <number>, "request_id": <number>,
  "consumer": "<string>"?, "reclaim": <bool>?, "visibility_ms": <number>? }
```

`consumer` names the member polling, stable across its restarts, and the broker
records the claims it hands out as that member's. A member is the name together
with the principal the connection authenticated as, so one principal's name
never reaches another's claims. A name must be 1 to 128 bytes; anything else is
refused with `invalid_request`.

With `reclaim: true`, the broker reserves for this connection every claim the
member holds from an older connection: the claims a process that restarted left
behind. They go to this connection ahead of everything else, records owed to
the group included, lowest offset first, over as many polls as `max_records`
takes; other members do not get them meanwhile. Each goes back as the same
delivery, at the `attempts` it had, so a restart never dead-letters one. A reserved claim that
lapses before it is taken back is owed to the whole group, like any lapsed
claim. The reservation is made once per connection: later polls on it that set
`reclaim` again are ordinary polls, as is any `reclaim` from a connection older
than the last one that reclaimed. So a client that always sets it, or two live
processes under one name, cannot keep taking claims still being worked on. Two
live processes under one name are still a mistake: the newer one takes what
the older held when it first reclaimed.

On a Raft stream shard a poll sent after a publish's ack hands that record
out, at every level, as a `StreamRead` includes it. A `Leader` ack under the
leader's lease and a `Quorum` ack on a stream that does not fsync on commit are
sent before the commit, so the poll first waits for the writes already
acknowledged to commit, with `wait_ms` 0 too. It hands out nothing above the
commit. If that wait takes longer than an election timeout the poll is refused
with a retryable error instead of answered without them.

On a Raft stream shard a group's claims are held by the shard's leader, with
the visibility as a lease, and a poll writes nothing to the log for a first
delivery. A record handed out again is answered only once its attempt count
is a group entry, so the next leader counts on from it. A change of leader
hands every claimed, unacknowledged record out again, possibly while its old
holder still works on it, and a first delivery's count can start again at 1.
A group set to `durable` writes its claims (offsets, attempts, the member,
the visibility) as a group entry, applied before the poll is answered, so the
next leader holds them. It records them as held on a connection older than
any of its own, so a member's first `reclaim` there takes them back. See
[GroupConfigure](#groupconfigure) for the setting and the default a new group
gets.

Both fields are optional and left out when unused, so an older broker reads the
request it always did. Only a broker that advertised `FEATURE_GROUP_CONSUMER`
honours them; an older one ignores them, so a client refuses a named poll to it.

Sent only to a broker that advertised `FEATURE_CONSUMER_GROUP`, and only to the
broker that leads the shard.

`wait_ms` is how long the broker may hold the request open waiting for work.
Omitted or `0` answers immediately, which is what a broker that predates
long-polling does with the field, so an older peer degrades to a plain poll
rather than misreading the request. The broker caps it at
`FELIX_GROUP_MAX_WAIT_MS`, so a client cannot hold a stream open indefinitely.
The wait bounds how long the broker looks, not whether it answers: an empty
`group_records` after the wait still means nothing was available.

The broker hands out at most 1,000 records per poll, and stops early once it has
read about 4 MiB of payload, whatever `max_records` asks for. A group also has
at most `FELIX_GROUP_MAX_IN_FLIGHT` records handed out and unsettled on a shard;
a poll at that cap is answered empty (after its wait) until acknowledgements,
hand-backs or lapsed claims free room.

`visibility_ms` is how long this poll's claims stand before the records are
owed to the group again. Omitted or `0` is the broker's
`FELIX_GROUP_VISIBILITY_TIMEOUT_MS`, and the broker caps it at
`FELIX_GROUP_MAX_VISIBILITY_MS`. A broker with consumer groups honours it
(`FEATURE_GROUP_CLAIM_CONTROL` is advertised with them).

### GroupRecords (server -> client)
```
{ "type": "group_records",
  "records": [{ "offset": <number>, "payload": "<base64>", "attempts": <number>,
                "skipped_before": <number>?, "skipped_reason": "<reason>"?,
                "publisher": "<principal>"?,
                "timestamp_micros": <number>? }],
  "request_id": <number> }
```

`attempts` counts deliveries including this one, so `1` is a first attempt and
anything higher is a redelivery. Absent means the broker did not report it,
which is not the same as a first attempt, and a consumer should not treat it as
one.

`skipped_before` is how many offsets directly below this record the broker
settled without delivering: generation-start records, which are not a client's,
records retention removed before the group reached them, and offsets a re-form
lost or skipped. Past a Raft shard's offset-rule marker, the shard's own entries take
no offset and add nothing. A gap in the
offsets a consumer receives that this count covers will never fill, and one it
does not cover is a record still to come. It is sent only to a client that
offered `FEATURE_GROUP_SKIPPED` in `Auth`, and left out when it is `0`, so any
other client gets the frame it always did. A broker that advertises the bit
reports it, so for that client an absent field means `0`.

`skipped_reason` says why those offsets hold nothing: `"removed"`,
`"lost_in_reform"`, `"skipped_by_reform"` or `"unknown"`, as in
[Skip reasons](#skip-reasons). It is sent whenever `skipped_before` is, and is
absent with it. A client echoing a record in a settle request may omit it; the
broker ignores both fields there.

`publisher` is the principal that published the record, when the broker
stored one (see [Event batch publisher](#event-batch-publisher)). It is sent
only to a client that offered `FEATURE_GROUP_PUBLISHER`, and left out when the
record has none.

`timestamp_micros` is when the record was appended, in microseconds since the
Unix epoch (see [Event batch timestamps](#event-batch-timestamps)). It is sent
only to a client that offered `FEATURE_RECORD_TIMESTAMPS`.

`term` is the term of the shard's Raft leadership the poll was served in. A
broker sends it on a Raft shard and leaves it out elsewhere. Clients ignore
it; the history checker records it with each delivery to tell two holders of
one record in one term from two in different ones.
It is part of the 0.8 baseline ([#3362](https://github.com/GetFelix/felix/issues/3362)), so it has no flag bit.

### GroupDeadLetters / GroupDiscard / GroupRedrive
```
{ "type": "group_dead_letters", "tenant_id": "...", "namespace": "...",
  "stream": "...", "shard": <number>, "group": "<string>", "request_id": <number> }
{ "type": "group_discard", ..., "offset": <number>, "request_id": <number> }
{ "type": "group_redrive", ..., "offset": <number>, "request_id": <number> }
```

Sent only to a broker that advertised `FEATURE_GROUP_DEAD_LETTERS`.

### GroupDeadLetterList (server -> client)
```
{ "type": "group_dead_letter_list", "offsets": [<number>], "request_id": <number> }
```

### GroupSeek / GroupDescribe / GroupDelete
```
{ "type": "group_seek", "tenant_id": "...", "namespace": "...", "stream": "...",
  "shard": <number>, "group": "<string>",
  "start": "earliest" | "latest" | { "offset": <number> },
  "if_new": <bool>?, "request_id": <number> }
{ "type": "group_describe", ..., "request_id": <number> }
{ "type": "group_delete", ..., "request_id": <number> }
```

A group's lifecycle on one shard. Sent only to a broker that advertised
`FEATURE_GROUP_ADMIN`, and only to the shard's leader. A stream with several
shards needs one request per shard; nothing cuts across them.

`group_seek` moves the group's cursor, backwards or forwards. `earliest` is the
oldest record the shard still holds, `latest` its committed tail when the seek
lands (held to the quorum mark on a `Quorum` stream, as a poll is), and an
`offset` outside those two is refused with `invalid_request`. A `Quorum` leader
that has no committed mark at its generation yet, just after a promotion, has no
committed tail to give: `group_seek`, `group_describe` and a consumer's first
`group_poll` are refused with `shard_unavailable` and reason `not_ready` until
the first mark. Retry them. With `if_new` the
group is moved only if it does not exist yet: it has no cursor and nothing has
been handed out from it. That is how a group is created somewhere other than
offset 0, and it is safe to send on every start of a consumer. `if_new` is left
out when false. Answered with `group_position`.

A seek voids every claim standing when it lands. The group's in-flight state is
replaced, and the new state takes no settle from a claim made before it: an ack
or nack for an offset at or above the new position is refused with
`stale_claim`, and the record is delivered again from there. One below it is a
duplicate and is taken, except a dead letter: an ack of a record on the
group's dead-letter list is refused with `stale_claim` (`fatal`) and the letter
stays listed, so a redrive can deliver it again. A seek keeps the group's dead letters below the new
position; those at or above it are cleared and delivered again from there, and
one that fails again is dead-lettered again.

`group_describe` is answered with `group_info`. `group_delete` removes the
group's cursor and dead letters and drops its in-flight state, and is answered
with `group_deleted`. A consumer that polls the group again starts it afresh at
offset 0, as with any new group.

`group_seek` and `group_delete` need `group.manage`; `group_describe` needs
`group.consume`, like the dead-letter list. Both writes are made under the
shard's write fence and acknowledged under the same rule as a group ack. Both
are entries in the shard's log, so they replicate with it.

`group_describe` and `group_dead_letters` are reads of the leader's state and
are checked like a `state_get`: refused with `shard_unavailable` when this
broker's lease has lapsed, or, in a fleet that reads by round, with
`leadership_lost` when a round after the read finds a newer leader. A deposed
leader would otherwise answer from state its successor has moved past.

### GroupPosition / GroupInfo / GroupDeleted (server -> client)
```
{ "type": "group_position", "offset": <number>, "moved": <bool>, "request_id": <number> }
{ "type": "group_info", "committed": <number>?, "tail": <number>,
  "in_flight": <number>, "owed": <number>, "dead_letters": <number>,
  "claims": "leader" | "durable", "request_id": <number> }
{ "type": "group_deleted", "existed": <bool>, "request_id": <number> }
```

`moved` is false when `if_new` found the group already there; `offset` is then
where it stands. In `group_info`, `committed` is left out for a group with no
cursor, `tail` is the shard's committed tail, so `tail - committed` is how far
behind the group is, and `owed` counts records owed again after a nack or a
lapsed claim. `owed` is the leader's memory, and starts again from zero when the shard
changes leader. `in_flight` starts from the claims the new leader rebuilt.
`claims` is how the group holds its claims on the shard (see
[GroupConfigure](#groupconfigure)); a group that was never configured reports
`leader`. On a shard that does not run Raft it is always `leader`.

### GroupConfigure
```
{ "type": "group_configure", "tenant_id": "...", "namespace": "...", "stream": "...",
  "shard": <number>, "group": "<string>", "claims": "leader" | "durable",
  "request_id": <number> }
```

Sets how a group holds its claims on one shard. Sent only to a broker that
advertised `FEATURE_GROUP_ADMIN`, and only to the shard's leader; a stream with
several shards needs one request per shard, as for `group_delete`. There is no
broker-wide default to change, because the shard's leader decides how a claim
is held and two leaders of one shard must agree.

- `durable`: every claim and extension is a group entry in the shard's log,
  applied before the poll or extension is answered, so the next leader holds
  it and two consumers never hold one record.
- `leader`: claims are the leader's memory, held for the visibility timeout. A
  new leader hands out again what the old one had handed out.

A new group's setting depends on the client that creates it, by its first
poll or a `group_seek`. One that offered `FEATURE_LEADER_CLAIMS` creates a
`leader` group. Any other client, such as one built before the setting existed
or a wire client of your own that does not offer the bit, creates a `durable`
group, so it keeps the claims it was built for: the setting is written in the
same proposal as the group's creation, before anything is handed out. Only
a stored setting counts, and it outlives a delete: a group that was set with
`group_configure`, or created `durable`, and is deleted and created again
keeps that setting whichever client creates it. A `leader` group created by a
client with the bit stores nothing, so after a delete the next creator's
default applies. A group that exists keeps its setting whichever client uses
it. A client without the
bit that polls a `leader` group gets leader-held claims: a change of leader
hands out again what it holds, and its first delivery's attempt count can
start again at 1. A group no client has created yet describes as `leader`.

A switch from `leader` to
`durable` writes the claims the leader holds, in the same proposal as the
setting, so from the answer on the next leader holds those claims too.

The setting is a group entry in the shard's Raft log and is answered with
`group_configured` once it has applied. It is kept by name, apart from the
group's cursor and claims: a `group_seek` or a `group_delete` leaves it, and a
group deleted and polled again keeps it. Only another `group_configure` changes
it. Sending the setting the group already has writes nothing. `claims` is
required; a request without it, or with any other value, is not decoded.

Needs `group.manage`, as `group_seek` does. A shard that does not run Raft has
no group table to keep the setting in, and refuses the request with
`invalid_request` (`fatal`).

### GroupConfigured (server -> client)
```
{ "type": "group_configured", "claims": "leader" | "durable", "request_id": <number> }
```

`claims` is the setting now in force.

### GroupAck / GroupNack
```
{ "type": "group_ack",  "tenant_id": "...", "namespace": "...", "stream": "...",
  "shard": <number>, "group": "<string>", "offset": <number>, "request_id": <number> }
{ "type": "group_nack", ... }
```

An offset at or past the shard's log tail was never handed out and is refused
with `invalid_request`. So is an offset that holds a log entry rather than a
record: a generation start, a trim record, or on a Raft shard one of the
group's own entries. A poll passes over these without
handing them out, so a `group_ack`, `group_nack`, `group_extend` or dead
letter naming one is refused, never answered `ok` (#2784). The group's in-flight state is kept in memory, so
after it is evicted (idle for 10 minutes) or the shard moves or fails over, a
fresh one is built. It takes a settle for any offset below the log tail it
first saw, since a claim made before it could be any of those. An offset
written after that and not yet handed out is refused with `stale_claim`
(`retry`): nothing was applied and the record will be delivered. An offset below the group's position is a harmless
duplicate and answered `ok`, with one exception: an ack of a redriven record
is refused with `stale_claim` unless the broker serving the group (the shard's
leader, or the broker holding a memory group) has handed it out as a new
delivery since the redrive. It comes from a consumer that held the record
before it was dead-lettered, so nothing is applied and the record is delivered
again. A claim a new leader restored from its predecessor does not count, since
the poll that wrote it may have failed before answering, and neither does that
claim handed back to its holder on reconnect: the ack is refused and the record
is delivered again once the claim lapses.

`group_nack` takes an optional `delay_ms`: the record is owed again only that
many milliseconds from now, rather than at once, so a consumer can back off a
retry without holding the record itself. Until then it keeps its place in
flight, counted against `FELIX_GROUP_MAX_IN_FLIGHT`, and nobody holds it, so it
cannot be extended. The redelivery counts as the next attempt as usual. The
broker caps the delay at `FELIX_GROUP_MAX_VISIBILITY_MS`. Omitted or `0` is at
once, so the frame is the one a nack always was. A broker with consumer groups
honours it.

`group_nack` also takes an optional `attempts`, naming the delivery being
handed back as `attempts` does on `group_extend`. When it is set, the nack is
refused with `stale_claim` (`fatal`) once that claim no longer stands, for the
same reasons an extension is: otherwise a nack arriving after the record went
out again would take it from whoever holds it now and, with a delay, hold it
back from everyone. A delayed nack is not a claim, so a second nack naming the
same delivery is refused too. Omitted or `0` hands back whatever claim stands,
as a nack always did. Sent only to a broker that advertised
`FEATURE_GROUP_CLAIM_CONTROL`; felix-client sends it with every nack, delayed
or not, and so do the Python and Node bindings.

### GroupExtend / GroupExtended
```
{ "type": "group_extend", "tenant_id": "...", "namespace": "...", "stream": "...",
  "shard": <number>, "group": "<string>", "offset": <number>,
  "attempts": <number>, "extend_ms": <number>, "request_id": <number> }
{ "type": "group_extended", "visible_ms": <number>, "request_id": <number> }
```

Keeps a claim standing for `extend_ms` from when the broker takes the request,
for a consumer still working on the record. Sent only to a broker that
advertised `FEATURE_GROUP_CLAIM_CONTROL`. The broker caps `extend_ms` at
`FELIX_GROUP_MAX_VISIBILITY_MS`, and `visible_ms` in the answer is what it
granted. `extend_ms` of `0` is refused with `invalid_request`.

`attempts` is the count the record was delivered with, and names that one
delivery. The extension is refused with `stale_claim` (`fatal`: retrying cannot
bring the claim back) once that claim no longer stands: it lapsed, the record
was handed out again at another attempt (a reclaim by the same member keeps
the attempt, so the delivery still stands), or a seek or eviction rebuilt the group's in-flight state. Without the check, a consumer
that lost a record could extend the claim of whoever holds it now, and keep it
from the group should that consumer die. A record nacked with a delay is not a
claim and cannot be extended either.

On a Raft stream shard an extension moves the leader's lease and writes
nothing; the next leader answers an extension of an old claim
`stale_claim`. On a `durable` group it is a group entry like a poll's claims, and the
next leader holds the record for the whole extension again from when it
takes over. A
group's in-flight state is not evicted while a claim stands, however long.

### GroupDeadLetter
```
{ "type": "group_dead_letter", "tenant_id": "...", "namespace": "...",
  "stream": "...", "shard": <number>, "group": "<string>", "offset": <number>,
  "request_id": <number> }
```

Gives up on one record for the consumer: the broker lists it as a dead letter of
the group, then finishes it, the same order it uses when a record runs out of
attempts, so a crash between the two leaves it listed and owed rather than
finished without a trace. `group_redrive` puts it back, and `group_discard`
drops it. Answered with `cache_ok`. Sent only to a broker that advertised
`FEATURE_GROUP_CLAIM_CONTROL`.

Like an ack, it is taken for any record the group has in play, whoever holds
the claim. A record already finished is refused with `invalid_request` and not
listed. An offset never handed out, or one from before a seek that the group
now owes, is refused as for an ack.

`group_extend`, `group_dead_letter` and a delayed `group_nack` need
`group.consume`, like an ack.

### CacheDelete
```
{ "type": "cache_delete", "tenant_id": "<string>", "namespace": "<string>",
  "cache": "<string>", "key": "<string>", "request_id": <u64|absent> }
```

Sent only to a broker that advertised `FEATURE_CACHE_DELETE`.

Answered with `cache_value` carrying the value that was removed, or a null value
if the key was not there, so a caller can tell a delete that did something from
one that did not.

### CachePutIf
```
{ "type": "cache_put_if", "tenant_id": "<string>", "namespace": "<string>",
  "cache": "<string>", "key": "<string>", "value": "<base64>",
  "ttl_ms": <u64|absent>, "condition": "absent" | { "version": <u64> },
  "request_id": <u64>, "lease_token": <bool|absent> }
```

Sent only to a broker that advertised `FEATURE_CACHE_CONDITIONAL`. Stores the
value only if the key's current entry meets `condition`: `"absent"` means the
key has no live entry (never written, deleted, or expired), and `{"version": n}`
means its live entry has version `n`. Answered with `cache_condition_result`.

The check and the write are one step on the key's owner: no other write to the
key lands between them. A write already accepted for the key but not yet
durable is waited for before the condition is checked, so two racing
`"absent"` puts cannot both apply. The answer waits on the same durability and
quorum as a plain `cache_put`, applied or not.

A key's version is the log offset of the put that wrote its value. It is
unique within the shard, only grows, and is kept when compaction moves the
value, so the same version read twice means nothing was written in between.
On a Raft cache shard several writes can share one log entry, each at its
own offset, so a version is the entry's base offset plus the write's place.
It says nothing about order across shards. A broker with no durable storage
keeps its cache in memory and has no log; there a version is a counter that
starts each run at the wall-clock time in microseconds, so a version read
before a restart does not match a value written after it. Nothing records
where the last run's counter stopped, since such a broker has no data
directory to keep it in, so two cases can still reuse a version across a
restart: the clock stepping back across the restart, and a run that averaged
more than one write per microsecond since it started followed by a restart
within that lead. A broker with durable storage is not affected.

This is a new request rather than a field on `cache_put` because a broker that
predates it ignores unknown fields, and would make the write unconditionally
and report success.

`lease_token: true` asks the broker to mint a lease token if the write
applies. It is sent only to a broker that advertised `FEATURE_LEASE_TOKEN`, and
left out otherwise, so the frame is the one an older broker reads. Before
writing anything, the broker refuses the request with `forbidden` when the
connection's token is a lease or delegated token, holds no lease template
naming this cache, or `key` cannot be part of a name. See
[Lease tokens](auth.md#lease-tokens).

### CacheDeleteIf
```
{ "type": "cache_delete_if", "tenant_id": "<string>", "namespace": "<string>",
  "cache": "<string>", "key": "<string>", "version": <u64>, "request_id": <u64> }
```

Sent only to a broker that advertised `FEATURE_CACHE_CONDITIONAL`. Removes the
key only if its live entry has `version`, checked as `cache_put_if` checks.
Answered with `cache_condition_result`. This is how a lease holder releases a
lease without removing one someone else has since taken.

### CacheConditionResult (server -> client)
```
{ "type": "cache_condition_result", "applied": <bool>,
  "version": <u64|absent>, "request_id": <u64>,
  "lease_token": { "token": "<jwt>", "expires_at": <unix seconds> } | absent,
  "lease_refused": "<string|absent>" }
```

`applied` says whether the write was made; a refusal is an answer, not an
error. After an applied `cache_put_if`, `version` is the version it wrote.
Otherwise it is the key's current version, and absent when the key has no live
entry (including after an applied `cache_delete_if`).

The lease fields answer only a `cache_put_if` that asked for a token. After
an applied write, `lease_token` is the token and when it expires. When the
token would already be expired (the caller's own token, or the entry's TTL,
ends now), `lease_refused` says so instead; the write still stands. A write
that did not apply carries neither. Both are left out of every other answer.

A broker that cannot route the request answers `error` as for any cache
request. A conditional write is never retried for the client after an
indeterminate forward: a retry of a put that applied would be refused by the
version it wrote.

### CacheWatch
```
{ "type": "cache_watch", "tenant_id": "<string>", "namespace": "<string>",
  "cache": "<string>", "key": "<string>|absent", "prefix": "<string>|absent",
  "shard": <u32|absent>, "from_offset": <u64|absent>,
  "retained": <bool|absent>, "subscription_id": <u64|absent> }
```

Sent only to a broker that advertised `FEATURE_CACHE_WATCH`. Subscribes to
changes for one cache key (`key`) or key prefix (`prefix`). Exactly one of the
two must be present; both or neither is refused rather than guessed at. An
empty `prefix` is every key in the shard.

A watch reads **one** shard, exactly as a stream subscription does. A `key`
watch resolves its own shard by hashing (the same resolution a `cache_get`
uses) and ignores `shard`. A `prefix` watch reads `shard`, because keys
sharing a prefix hash to different shards; a whole multi-shard cache is one
watch per shard. Absent means 0 on a single-shard cache and is refused with an
`Error` on a multi-shard one: reading shard 0 there would cover only the keys
that hash to it while looking like a complete prefix watch. `cache_shards` says
how many shards to watch.

`from_offset` is where to resume: the first change the client has *not* seen,
so a client checkpoints the offset it last handled plus one. Absent means from
now: live changes only. An offset past the tail is refused with
`subscribe_cursor_error` rather than silently reinterpreted. Watches are served
by the shard's owner and redirected (`not_leader`) elsewhere, like subscribes.

`retained` asks for current state first: each matching key's current value
(MQTT's retained message), then live changes. Sent only to a broker that
advertised `FEATURE_CACHE_WATCH_RETAINED`: an older watch-capable broker would
ignore the unknown field and serve a live-only watch, the client silently
missing exactly the state it joined for. Refused alongside `from_offset`:
the replay already reconstructs the state a retained start shortcuts, and
serving both would hand over every value twice.

### CacheWatchStarted (server -> client)
```
{ "type": "cache_watch_started", "subscription_id": <u64>,
  "resume_offset": <u64>, "resnapshot": <bool|absent>,
  "retained_count": <u64|absent> }
```

Confirms the watch. The same `subscription_id` arrives in the
`event_stream_hello` that opens the unidirectional stream carrying the watch's
changes. The binding is identical to a stream subscription's.

`resume_offset` is the offset live delivery begins at: every change at or past
it is delivered, and everything before it was covered by the replay or the
snapshot. `resnapshot` (absent means false) is true when `from_offset` named
history that compaction has already collapsed; the watch then begins with each
matching key's **current value** instead of the collapsed history. This is the same
snapshot-plus-changes contract the control plane's assignment watch uses, and
never a silent gap.

On a Raft cache shard the history is the recent changes each member keeps in
memory while the shard is watched on any member of its group, so a resume
replays on whichever member it reaches, the new leader after a failover
included. A resume from before the oldest change that member kept gets
`resnapshot: true`.

`retained_count` is how many retained values follow before live delivery, and
is present exactly when the watch asked for retained delivery. `0` is the
defined "no retained value" answer: joining an empty key is an answer, not a
silence indistinguishable from a slow key. Once this many changes have
arrived, the client holds the current state. A key whose newest write raced
past `resume_offset` during establishment can be absent from the retained set;
its change is already queued and arrives as the first live event, folding to
the same state.

### CacheEvent (server -> client)
```
{ "type": "cache_event", "key": "<string>", "value": "<base64|absent>",
  "offset": <u64>, "expires_at_millis": <u64|absent>,
  "skipped_before": <u64|absent>, "skipped_reason": "<reason>"|absent }
```

One change on the watch's event stream. An absent `value` means the key was
deleted. `offset` is the change's cache-log offset, the resume anchor.
`expires_at_millis` is absolute Unix milliseconds, `0` or absent meaning never.

Offsets on a watch are sparse: other keys' changes consume them, and so do
writes that changed nothing, such as a refused conditional write, which on a
Raft cache shard still takes its offset. So a gap between consecutive offsets
is **not** a drop signal here, the way it is for a stream subscription.
`cache_watch_lagged` is.

`skipped_before` and `skipped_reason` (see [Skip reasons](#skip-reasons)) are
reserved for offsets the watch passes over. Today the broker never passes over
a hole in a cache watch: a resume below what a member kept, a re-form gap, a
trim or a snapshot install ends in a resnapshot (`resnapshot` on
`cache_watch_started`) or `cache_watch_lagged`, so the count is `0` and both
fields are left out. They are in the 0.8 format so a later release can report
a skip without a new flag, and would go only to a client that offered `0x0800`
in `client_flags`.

### CacheWatchLagged (server -> client)
```
{ "type": "cache_watch_lagged", "resume_from": <u64> }
```

The watch fell behind and its queue dropped changes; the broker delivers
everything already queued, sends this, and finishes the event stream.
`resume_from` is the offset of the first missed change: re-watching with
`from_offset = resume_from` is gapless. Loss is loud by construction, because
sparse offsets would otherwise hide it.

### CounterAdd
```
{ "type": "counter_add", "tenant_id": "<string>", "namespace": "<string>",
  "cache": "<string>", "key": "<string>", "delta": <i64>, "request_id": <u64> }
```

Sent only to a broker that advertised `FEATURE_COUNTERS`. Applies a signed
delta (negative to subtract) and is answered with `counter_value` carrying
the sum *including* this delta, so incrementing and learning where you stand
is one round trip.

A counter is scoped exactly as a cache key is: the same registered cache
scope, the same key-to-shard hash, the same owner, the same forwarding from a
non-owner. It lives beside the cache, not in it: a counter and a cache value
may share a key and are unrelated, and a cache watch does not see counter
changes.

**Delivery is at least once.** A client that retries an add after a lost
acknowledgement counts twice: deltas carry no dedupe identity. An application
that cannot tolerate a double-count keeps its own idempotency key outside the
counter. See `docs/projections.md` for the decision.

### CounterGet
```
{ "type": "counter_get", "tenant_id": "<string>", "namespace": "<string>",
  "cache": "<string>", "key": "<string>", "request_id": <u64> }
```

Answered with `counter_value`.

### CounterValue (server -> client)
```
{ "type": "counter_value", "value": <i64|absent>, "request_id": <u64> }
```

An absent `value` means the counter has never been written, a different
answer from a sum of zero, exactly as a cache miss differs from a stored
empty value.

### Commit
```
{ "type": "commit", "tenant_id": "<string>", "namespace": "<string>",
  "stream": "<string>", "entity_key": "<base64>", "event": "<base64>",
  "changes": [ { "op": "put", "key": "<string>", "value": "<base64>" },
               { "op": "delete", "key": "<string>" } ],
  "request_id": <u64>, "expected_offset": <u64, optional>,
  "shard": <u32, optional> }
```

Appends `event` and applies `changes` to the shard of `stream` that
`entity_key` routes to, or to `shard` when it names one, as one record. Every reader sees all of it or none of
it. Answered with `commit_ok`, or with `error`; a broker that does not lead
the shard answers `not_leader` to a client that offered `FEATURE_REDIRECT`,
and never forwards a commit. A cluster member refuses one until the fleet has
finalized `atomic_commit`. Sent only to a broker that advertised
`FEATURE_ATOMIC_COMMIT`. Semantics in [`atomic-commit.md`](atomic-commit.md).

`expected_offset` makes the commit conditional, the same check `publish_if`
makes: it is written only if it would land at exactly that offset, so nothing
was appended to the shard since the writer saw its tail. Refused, it is
answered with `publish_refused` and `offset_mismatch`, and neither its event
nor its state is written. The check is on the whole shard, not on the keys the
commit writes. Sent only to a broker that advertised
`FEATURE_PUBLISH_CONDITIONAL`: an older one ignores the field and would commit
unconditionally. Absent, the frame is the one every client sent before.

On a stream shard that runs on Raft (`docs/per-shard-raft.md`, "Atomic
commits") two things differ. A cluster member also refuses a commit until the
fleet has finalized `raft_atomic_commit`, with `error` (`invalid_request`)
naming it, since an older member could not read the entry. A refused
conditional commit is decided as a refused `publish_if` is there: nothing is
appended, no offset is consumed, and the tail in `offset_mismatch` is the
shard's next offset. A commit is answered once its state updates are
readable, so a `state_get` after `commit_ok` sees them.

### CommitOk (server -> client)
```
{ "type": "commit_ok", "request_id": <u64>, "offset": <u64> }
```

The commit is durable, on a majority for a `Quorum` stream. `offset` is where
its event is read and the version of every key it wrote.

### StateGet
```
{ "type": "state_get", "tenant_id": "<string>", "namespace": "<string>",
  "stream": "<string>", "entity_key": "<base64>", "key": "<string>",
  "request_id": <u64>, "shard": <u32, optional> }
```

Reads `key` in the state of the shard `entity_key` routes to, or of `shard`
when it names one. Answered with `state_value`. Sent only to a broker that
advertised `FEATURE_ATOMIC_COMMIT`.

### Named shards

`publish_idempotent`, `publish_if`, `commit` and `state_get` take an optional
`shard`, and a binary publish batch names one with
[`EXT_PUBLISH_SHARD`](#naming-a-shard-in-a-binary-batch). When it is present the broker uses it as
the shard and does not hash `key` or `entity_key`; they still travel, and
mean what they did to anything else that reads them. It is for a writer that
owns its partitioning, one shard per partition, which otherwise has to search
for keys that happen to hash where it wants them.

- A shard at or past the stream's shard count is refused with `error` or
  `publish_error` (`invalid_request`), and nothing is written. It is never
  wrapped onto another shard. The count is the one a key is hashed against:
  the routing snapshot's on a cluster member, 1 on a single broker. A cluster
  member whose snapshot does not know the stream yet answers a shard past 0
  with a retryable `shard_unavailable` (`not_assigned`) instead.
- Reads that hash a key do not follow a named shard. A `state_get` by
  `entity_key` reads the key's hashed shard, not state a commit wrote to
  another named shard; read it with `shard`. Likewise a reader that picks the
  shard to subscribe to by hashing a key, and filters by key, does not see a
  record named to another shard.
- A named shard is not checked against a `publish_width` declaration, since no
  width chose it.
- Ownership, forwarding, fences, quorum waits and per-shard producer sequences
  apply to the named shard exactly as to a hashed one. A forwarded publish
  already carries its shard, so the owner writes the shard that was named.
- Only stream writes take it. Cache and counter requests have no `shard`: a
  cache value is found by hashing its key on every get, watch and delete, so a
  value written elsewhere could not be found. A queue is a stream read through a
  consumer group, which already reads one named shard at a time.

Sent only to a broker that advertised `FEATURE_EXPLICIT_SHARD`. An older broker
ignores the unknown field and routes by the key, so the record lands on some
other shard and nothing says so. Absent, every frame is byte-identical to the
one sent before the field existed. A binary publish names its shard with
`EXT_PUBLISH_SHARD`, which is in the broker baseline, so it needs no feature
bit.

### StateValue (server -> client)
```
{ "type": "state_value", "value": "<base64>|null", "version": <u64|absent>,
  "as_of": <u64|absent>, "request_id": <u64> }
```

`version` is the offset of the commit that wrote `value`. `as_of` is the
offset of the last commit the answer reflects: every commit at or below it,
and none after. A null `value` is a key never written or deleted.

### OffsetForTime
```
{ "type": "offset_for_time", "tenant_id": "<string>", "namespace": "<string>",
  "stream": "<string>", "shard": <u32>, "at_micros": <u64>, "request_id": <u64> }
```

Asks for the first offset on one shard of a durable stream whose record was
appended at or after `at_micros` (microseconds since the Unix epoch). Answered
with `offset_value`. Needs `stream.subscribe`, since the answer is a place to
subscribe from. Only the shard's leader answers; any other broker answers
`not_leader` to a client that offered `FEATURE_REDIRECT`, and an error
otherwise. An in-memory stream stores no times and is answered with an error.
Sent only to a broker that advertised `FEATURE_RECORD_TIMESTAMPS`.

The broker binary-searches the shard's append times below the point a
subscriber may read to, the committed mark on a `Quorum` stream. That assumes
times rise with the offset. They are the leading broker's clock at append, so
if that clock steps back, or a new leader's clock is behind the old one's, the
answer is near the first such record rather than exactly it. Kafka's
`ListOffsets` by time has the same caveat, and the Kafka listener uses the same
search.

### OffsetValue (server -> client)
```
{ "type": "offset_value", "offset": <u64|absent>, "request_id": <u64> }
```

`offset` is left out when no readable record is that recent: subscribe at
`latest` to wait for one. A time older than every record the shard still holds
answers with the oldest.

### StreamRead
```
{ "type": "stream_read", "tenant_id": "<string>", "namespace": "<string>",
  "stream": "<string>", "shard": <u32>, "from": <u64>, "end": <u64>?,
  "max_records": <u32>?, "max_bytes": <u64>?, "request_id": <u64> }
```

Reads one page of a durable stream shard's records, from `from` and stopping
before `end`, and answers with `stream_records`. Unlike `subscribe`, it
registers no subscriber and never runs on into live delivery, so it suits
loading a known slice of history: a match's events up to a snapshot offset, a
page in a UI, a single record at a known offset. A longer range is read page by
page, each one from the last answer's `next_offset`.

- `end` left out lets the page run to the committed tail.
- `max_records` and `max_bytes` left out, or `0`, take the broker's caps. The
  broker caps both anyway: records at `FELIX_DURABLE_MAX_RECORDS_PER_READ`,
  payload at 4 MiB. A single record larger than the byte budget still comes
  back, alone.
- The page holds only records that will stay: on a `Quorum` stream nothing at
  or past the committed mark, on a Raft shard nothing past its commit, and
  otherwise under `FsyncMode::OnCommit` nothing not yet synced. It never waits
  for more. A page that reaches that point comes back
  short or empty, and asking again later from `next_offset` picks up what has
  been committed since.
- On a Raft shard a read sent after a publish's ack includes that record, at
  every level. An ack sent on enqueue is the exception: it comes before the
  write. A `Leader` ack under the leader's lease and a `Quorum` ack on a
  stream that does not fsync on commit are sent before the commit, so the read
  first waits for the writes already acknowledged to commit. If that takes
  longer than an election timeout the read is refused with a retryable error
  instead of answered without them.
- A `Quorum` leader that has not committed anything at its generation yet,
  just after a promotion, answers `shard_unavailable` with reason `not_ready`
  instead of a page. Retry it: an empty page is only ever an answer at the
  committed tail.
- `from` below the oldest retained offset is answered with
  `subscribe_cursor_error` and `too_old`, and `from` past the shard's tail with
  `in_future`, the same as a subscribe. `end` at or below `from` is an empty
  page.

Needs `stream.subscribe` on the stream, since it reads what a subscription
would. Only the shard's leader answers; any other broker answers `not_leader`
to a client that offered `FEATURE_REDIRECT`, and an error otherwise. An
in-memory stream has no log to read and is answered with an error. Sent only
to a broker that advertised `FEATURE_STREAM_READ`.

### StreamRecords (server -> client)
```
{ "type": "stream_records",
  "records": [{ "offset": <u64>, "payload": "<base64>",
                "publisher": "<principal>"?, "timestamp_micros": <u64> }],
  "next_offset": <u64>, "request_id": <u64> }
```

Records come in offset order. `next_offset` is where the next page starts. It
is not always the last record's offset plus one: offsets that hold no record a
client is given, such as a leader's generation-start records, are passed over.
Once it reaches `end`, the range is done. An empty page with `next_offset`
unchanged means nothing committed lies there yet.

`publisher` is the principal that published the record, when the broker
recorded one (see [Event batch publisher](#event-batch-publisher)).
`timestamp_micros` is when it was appended (see
[Event batch timestamps](#event-batch-timestamps)). Both are sent to every
client that reads, since the message is new.

### StreamShards
```
{ "type": "stream_shards", "tenant_id": "<string>", "namespace": "<string>",
  "stream": "<string>", "request_id": <u64> }
```

Sent only to a broker that advertised `FEATURE_STREAM_SHARDS`.

A subscription reads one shard, so a client consuming a whole stream needs to
know how many there are; nothing else on the wire says. Scoped to the client's
own tenant, and answered from the broker's routing snapshot, so it can be stale
in exactly the way any routing answer can.

### StreamShardsView (server -> client)
```
{ "type": "stream_shards_view", "shards": <u32>, "request_id": <u64>,
  "routing": "jump_hash",
  "ack_durability": { "ack_at": "write", "copies": "quorum", "fsync": "periodic" } }
```

`0` means this broker knows nothing of that stream, which is **not** the same as
one shard. A client that rounded it up would read shard 0 and call it the
stream.

`routing` says how the stream maps routing keys to shards: `modulo` or
`jump_hash`, computed by `felix_wire::routing::shard_for_routing`. It is sent
only for a `jump_hash` stream; absent means `modulo`, so a modulo stream's
answer is byte-identical to what a broker sent before the field existed. A
client that routes keyed publishes itself must use it, or it computes a
different shard than the broker does.

#### AckDurability

`ack_durability` says what the broker has done by the time it acknowledges a
publish to this stream. It is sent only to a client that offered
`FEATURE_ACK_DURABILITY` and only for a stream the broker knows, so every other
client reads the frame it always did, byte for byte. A client that offered the
bit and gets no field is talking to a broker that does not say, which is not
the same as "no guarantee".

| Field | Values | Meaning |
| --- | --- | --- |
| `ack_at` | `enqueue`, `write` | `enqueue`: the ack is sent before the record is written, so it says only that the broker accepted the publish. `write`: it is sent after the write. |
| `copies` | `leader`, `quorum` | `leader`: the owning broker holds it, and replicas may still be catching up. `quorum`: a majority of the shard's replica set, the leader included, holds it. Reported only when the stream has a log and every one of its shards has a replica besides its leader in this broker's routing snapshot; otherwise `leader`. |
| `fsync` | `none`, `periodic`, `on_commit` | The sync policy of the log, absent for a stream with no log. `none`: survives a process crash, not a machine crash. `periodic`: a machine crash can lose what was acknowledged since the last sync. `on_commit`: synced before the ack. |

What it does not say:

- It is the weakest across the stream's shards: one shard another broker owns, or without a replica, makes the whole view the weaker answer. It describes the broker that answered, as it is configured now. `fsync` is that
  broker's own setting; under `quorum` each member syncs by its own, so a fleet
  is expected to run one policy. Nothing on the wire checks it.
- `quorum` with `fsync: periodic` means a majority has the record written, not
  synced. Losing that majority to a machine crash inside the interval loses it.
- `quorum` with `fsync: on_commit` means a majority synced the record, and
  the leader that answers need not be one of them. If the leader's own fsync
  fails after its followers have synced the record, the publish is acknowledged
  and the leader's copy stops.
- It is a view of the stream's settings, not a receipt. The ack of one publish
  can be stronger than reported (a publish this broker forwards to another
  owner is answered after the owner's write whatever `ack_at` says), never
  weaker.
- It says nothing about reads. Whether a read reflects every acknowledged
  write is a separate question this field does not answer.

### PublishWidth
```
{ "type": "publish_width", "tenant_id": "<string>", "namespace": "<string>",
  "stream": "<string>", "shards": <u32>, "routing": "jump_hash" }
```

Sent only to a broker that advertised `FEATURE_PUBLISH_WIDTH`, on a control
stream that carries publishes. No answer.

The width the client routed the keyed batches that follow to `stream` by: the
`stream_shards_view` it holds. `routing` is absent for `modulo`, as there.

A client picks the publish stream for each key from that width, one writer per
shard. If the stream is deleted and created again at another width, a client
that has not heard keeps the old one, and two keys that now share a shard can
go out on two writers, reaching the shard in either order. So the broker holds
the last `publish_width` per control stream and checks every keyed batch to
the stream it names (`publish_idempotent` and the binary batch
frames) against its own routing snapshot. A batch whose declared width or
mapping differs (the mapping only counts past one shard) is not written: refused with `stale_width` when acknowledged,
dropped when not. Unkeyed batches, single `publish` messages and batches to
other streams are not checked, and neither is a stream the snapshot does not
know (a deleted one is answered `not_found` as before) or any stream on a
broker with no cluster, where every stream is one shard.

A client sends one ahead of a keyed batch whenever the width differs from the
last one that control stream carried, so a stream with one shard's publishes
on it sends one once. If it could not learn the width (the ask failed, or the
broker answered 0 because it does not know the stream yet), it declares one
shard and asks again every 200 ms while it publishes. A stream with more shards
refuses those batches, since the client could not tell which writer they belong
on. A batch that names its shard needs no width. Because a
fire-and-forget publish hears no refusal, the Rust client also asks
`stream_shards` again every 5 seconds (plus up to a second of jitter) while it
publishes to a stream, pipelined over one long-lived control stream per
client and matched by `request_id`, and gives up a re-ask after 2 seconds. Only a broker that advertised the bit on
that very control stream is sent `publish_width`.

### CacheShards
```
{ "type": "cache_shards", "tenant_id": "<string>", "namespace": "<string>",
  "cache": "<string>", "request_id": <u64> }
```

Sent only to a broker that advertised `FEATURE_CACHE_SHARDS`.

How many shards a cache has, so a client knows how many prefix watches to
open. It's a separate request rather than a field on `stream_shards` because
an older broker would ignore the field and answer for a stream with the same
name. Scoped to the client's tenant and answered from the routing snapshot.

### CacheShardsView (server -> client)
```
{ "type": "cache_shards_view", "shards": <u32>, "request_id": <u64> }
```

`0` means the broker doesn't know the cache. A registered cache that hasn't
been placed yet counts as one shard, as it does for `cache_watch`.

### ShardOwners
```
{ "type": "shard_owners", "tenant_id": "<string>", "namespace": "<string>",
  "name": "<string>", "kind": "stream|cache", "request_id": <u64> }
```

Sent only to a broker that advertised `FEATURE_SHARD_OWNERS`.

Which broker owns each shard of a stream or cache. Without it a client learns
an owner only by sending something to the shard and being redirected or
forwarded. `kind` is required because a stream and a cache may share a name.
Scoped to the client's tenant and answered from the routing snapshot, the same
one `stream_shards` and `cache_shards` read, so the shard counts agree.

### ShardOwnersView (server -> client)
```
{ "type": "shard_owners_view", "request_id": <u64>,
  "owners": [ { "shard": <u32>, "node_id": "<string>", "addr": "host:port",
                "generation": <u64>, "unavailable": "<reason>" } ] }
```

One entry per shard, in shard order. Empty means the broker knows nothing of
the name. Each entry is what a request for that shard would be dispatched to:

- An owned shard has `node_id`, `generation`, and `addr` when the cluster has
  been told where clients reach that broker. On a Raft shard the generation is
  the leader's Raft term as the answering broker knows it, or `0` when that
  broker holds no member of the shard; otherwise it is the assignment's
  generation.
- A shard nobody can serve right now has no `node_id` and gives the
  `shard_unavailable` reason in `unavailable` (`not_assigned`,
  `owner_unavailable`, `not_ready`, `moving`, ...).
- A broker not in a cluster answers one shard with no `node_id` and
  `generation` 0: it serves everything itself.

Absent fields are left out rather than sent as `null`.

### ShardInspect
```
{ "type": "shard_inspect", "tenant_id": "<string>", "namespace": "<string>",
  "name": "<string>", "kind": "stream|cache", "shard": <u32>,
  "request_id": <u64> }
```

Sent only to a broker that advertised `FEATURE_INSPECT` in its extended
feature word.

An operator's question: this broker's own view of one shard. It needs
`node.view:cluster:*` and nothing else. Only a grant spelled exactly
`cluster:*` counts; a wildcard such as `node.view:*` does not, so no grant a
tenant admin can write reaches it. The request may name any tenant, because
the cluster scope is no tenant's. A token without the grant gets
`error` with code `forbidden` and the stream stays open.

The broker answers from snapshots its Raft engine and routing feed
publish. It never forwards the request, never opens a log that is not open
already, and never changes anything. To see a shard from several brokers, ask
each of them.

### ShardInspectInfo (server -> client)
```
{ "type": "shard_inspect_info", "request_id": <u64>,
  "view": {
    "node_id": "<string>", "shards": <u32>,
    "role": "leader|follower|none", "phase": "<phase>", "serving": <bool>,
    "reason": "<reason>", "detail": "<sentence>", "generation": <u64>,
    "assignment": { "generation": <u64>, "leader": "<node>",
                    "replicas": ["<node>"], "draining": true,
                    "successor": "<node>" },
    "fence": { "took": ["<node>"], "pending": ["<node>"], "attempts": <u32>,
               "retry_in_ms": <u64> },
    "lease": { "held": <bool>, "remaining_ms": <u64> },
    "tail": <u64>, "committed": <u64>, "accepted_generation": <u64>,
    "replicas": [ { "node_id": "<node>", "role": "follower|learner",
                    "next_offset": <u64>, "lag": <u64>, "fence": <bool>,
                    "state": "<state>", "halted": "<reason>" } ],
    "raft": { "role": "leader|candidate|follower|learner|stopped",
              "term": <u64>, "leader": "<node>", "last_index": <u64>,
              "committed": <u64>, "voters": ["<node>"],
              "stopped": { "term": <u64>, "error": "<string>" } } } }
```

Every field after `serving` is left out when it does not apply. The words are
strings rather than a closed set, so a later broker can add one without an
older reader failing to decode the answer.

- `shards` is how many shards the stream or cache has by this broker's
  routing, `0` when it knows nothing of it. A client inspecting a whole
  stream asks shard 0 first and learns the count from it.
- `role` is this broker's place in the assignment its routing holds.
  `phase` is `active` for the leader of a Raft group here, `failed` when this
  broker could not open its copy of the shard, with the error in `detail`, and
  `unassigned` otherwise.
- `serving` is false with a `reason` whenever this broker does not take writes
  for the shard: `not_assigned_here` (another broker leads it), `opening`
  (its routes name this broker, and no group runs the shard here) or `failed`
  (its copy here did not open).
- `fence` is never set: no shard waits for its replicas to take a
  generation before it serves.
- `committed` is a leader's commit mark: every record below it is held by a
  majority. Only the leader of a `Quorum` shard has one.
- `tail` and `accepted_generation` come from this broker's copy of the log,
  and only when that log is open here.
- `replicas` is a leader's view of every other replica: the next offset it
  ships, how far behind the tail that is, and `state`, one of `shipping`,
  `stalled`, `copying` (a move's destination), `rebuilding`, `halted` (with the
  reason, as `/replication/halted` names it). A follower answers
  with none.
- `raft` is this broker's member of the shard's Raft group, present only when
  it holds one or its copy was stopped. `leader` is the broker the member follows while it hears
  one, itself included; `last_index` is the last entry in its log and
  `committed` the commit index it knows of. `voters` are the brokers that vote
  in the group by the latest membership the member's log holds. A member
  removed from the group never hears of it, so it goes on naming itself a
  follower with the old voters; the leader's list is the one to trust. The
  cluster test harness reads it to wait for a leader whose log a majority of
  those voters holds.
  `stopped` is set when a storage error, such as a failed fsync, stopped
  this broker's copy and it has not heard a leader since: the term it
  stopped at and the error. This is the only answer that carries the error:
  a client refused for the shard is told only that the copy stopped. While
  the copy is closed `raft` is still
  present, with `role` `stopped` and only `term` and `stopped` set.

The answer is bounded by the shard's replica set. A broker not in a cluster
answers `role` `leader` and `phase` `active` for a stream or cache it holds,
with no generation, assignment or replicas.

### SubscriptionsList
```
{ "type": "subscriptions_list", "request_id": <u64>,
  "filter": { "tenant_id": "<string>", "namespace": "<string>",
              "stream": "<string>", "shard": <u32>,
              "principal": "<string>", "dropping": true },
  "limit": <u32>,
  "cursor": { "tenant_id": "<string>", "namespace": "<string>",
              "stream": "<string>", "shard": <u32>, "subscriber_id": <u64> } }
```

Sent only to a broker that advertised `FEATURE_INSPECT`. Same permission as
`shard_inspect`: `node.view:cluster:*`, exactly, and a token without it gets
`error` with code `forbidden` while the stream stays open. The answer names
principals and client addresses across every tenant, which is why a tenant
grant does not reach it.

An operator's question: one page of the subscriptions this broker serves.
Every filter field is optional and each one set narrows the list. `principal`
matches the `sub` of the token the subscribing connection authenticated with;
`dropping` keeps only subscriptions whose queue has dropped records. `filter`
may be left out entirely.

`limit` defaults to 100 and is capped at 1000. Subscriptions are listed by
shard (tenant, namespace, stream, shard) and then by subscriber id. `cursor`
is the `next_cursor` of the previous page, and the next page starts after it.
A subscriber id is never reused within a shard, so a subscriber that leaves or
joins between pages neither repeats nor shifts what follows.

The broker answers from each shard's fanout snapshot, the list a publish
already reads without a lock. It never forwards the request and never touches
a subscriber's queue.

### SubscriptionsListInfo (server -> client)
```
{ "type": "subscriptions_list_info", "request_id": <u64>,
  "node_id": "<string>",
  "subscriptions": [
    { "tenant_id": "<string>", "namespace": "<string>", "stream": "<string>",
      "shard": <u32>, "subscriber_id": <u64>, "subscription_id": <u64>,
      "connection": <u64>, "peer": "<ip:port>", "principal": "<string>",
      "policy": "block|drop_new|drop_old", "depth": <u64>, "capacity": <u64>,
      "dropped": <u64>, "position": <u64>, "tail": <u64>, "age_ms": <u64> } ],
  "next_cursor": { ... } }
```

- `node_id` is the answering broker, empty outside a cluster.
- `subscriber_id` is the shard's own id for the subscriber.
  `subscription_id` is the id the client sees on its `event_stream_hello`.
- `connection` is the broker's id for the QUIC connection, `peer` its remote
  address, and `principal` the token's `sub`. All three are left out for a
  subscriber with no client connection, and for a moment while a new one is
  set up.
- `policy` is the stream's overflow policy. `depth` and `capacity` count
  batches in the subscriber's queue, not records. With `drop_new` or
  `drop_old`, a publish that finds the queue full drops that batch for this
  subscriber only.
- `dropped` counts records dropped since the subscription started.
- `position` is one past the last offset taken from the queue to be written
  to the client. It is left out on a stream without offsets (in memory), and
  until the first live batch after a replay. `tail` is the shard's next
  offset, so `tail - position` is how far behind the subscriber is.
- `next_cursor` is left out on the last page.


### CacheValue (server -> client)
```
{ "type": "cache_value", "key": "<string>", "value": "<base64|null>",
  "version": <u64|absent> }
```

`version` is the value's version, for a `cache_put_if` or `cache_delete_if` to
compare against. It is sent only on a get's answer, only on a hit, and only to
a client that offered `FEATURE_CACHE_CONDITIONAL`, so any other client's frame
is byte-identical to the one it always got. A broker forwarding the get to an
owner that predates versions answers without one.

### Ok
```
{ "type": "ok" }
```

### Error
```
{ "type": "error", "message": "<string>",
  "code": "<error code>", "retry": "<retry class>",
  "detail": { "reason": "<string>", "retry_after_ms": <u64>, "limit_bytes": <u64> } }
```

A request failed. `message` is prose for people. `code`, `retry` and `detail`
are always sent. Every field of `detail` is optional. See [Error codes](#error-codes).

`publish_error` carries the same three optional fields next to its
`request_id` and `message`.

## Semantics (v1)
- Subscribe starts at the tail unless `start` asks otherwise; a durable stream
  can be replayed from any retained offset. History read from disk joins live
  delivery with no gap and no duplicate; see
  [durable storage](durable-storage.md#resuming-a-subscription).
- A subscription has no end unless `subscribe` carries `end`: otherwise replay
  runs on into live delivery. To read a bounded range and stop, give it an
  `end`, or page it with [`stream_read`](#streamread).
- An acknowledged publish is answered once for the whole batch. An unacknowledged
  one is not answered.
- A stream may carry several acked publishes before any is answered. Answers
  come back in completion order, matched by `request_id`, unless the client
  negotiated [pipelining](#pipelined-publishes), in which case they come back
  in the order the stream carried the publishes. Then an in-memory stream's ack
  can wait behind an earlier durable publish's commit ack on the same stream.
  A pipelining client that also negotiated
  [answers on completion](#answers-on-completion) gets that order only among its
  idempotent publishes.
- CachePut returns `ok` when stored (TTL is optional).
- CacheGet returns `cache_value` with `null` when missing/expired.
- CacheDelete returns `cache_value` carrying whatever was removed, and `null`
  when the key was not there. Removing a key that does not exist is an answer,
  not an error.
- CachePutIf and CacheDeleteIf return `cache_condition_result`: whether the
  write was made, and the version that answers it. The condition check and the
  write are atomic per key.
- CacheWatch delivers each applied write for its key or prefix (a put with its
  value, a delete as a change with none) in the cache shard's write order,
  each carrying its log offset. Resume by offset replays `[from_offset, tail)`
  from the cache's log before live delivery, joined without a gap or a
  duplicate by the same register-before-read discipline a stream resume uses. A
  resume whose history compaction collapsed is answered with `resnapshot: true`
  and current values; a watch that falls behind is ended with
  `cache_watch_lagged` naming the offset to re-watch from. TTL expiry is a
  change: the shard's leader writes a delete for an entry after its TTL passes,
  and watchers receive it as a delete. The leader's expiry pass runs once a
  second and writes at most 1024 deletes per shard per pass, so under a mass
  expiry the deletes lag. An expiry is permanent once written, even if the
  leader's clock had jumped forward.
- A `retained` CacheWatch delivers current state first: each matching key's
  current value at the offset of the write that produced it, then live changes
  from `resume_offset`, so a client joins and immediately holds the state
  without waiting for the next write. `retained_count` in the confirmation
  bounds the state phase, `0` meaning the key or prefix held nothing, which is
  an answer rather than a silence. The join is gapless and unambiguous: the
  same register-before-read discipline as a resume, with duplicates detectable
  by offset.
- CounterAdd folds a signed delta into a durable running sum and answers with
  the sum including it; CounterGet reads the current one, with never-written
  distinct from zero. The sum survives restart, compaction (which collapses
  applied deltas into a checkpoint without renumbering the log), and leader
  failover (the counter log replicates beside its cache shard). At-least-once:
  a retried add double-counts, stated where the semantics are.
- GroupPoll returns `group_records`, which may be empty: nothing was available
  is an answer, not an error. Each record is claimed until the broker's
  visibility timeout lapses, after which it is handed to whoever polls next.
- GroupAck and GroupNack return `cache_ok`. An ack finishes a record; a nack
  hands it back for immediate redelivery rather than after the timeout.
- **Only the broker leading a shard serves its groups.** Any other refuses with
  `error` rather than an empty batch, because the claim and the acknowledgement
  have to reach the same in-flight state; two brokers each keeping their own
  would hand out the same records.
- Backpressure: v1 is best-effort; subscribers may miss events if they fall
  behind. With event offsets negotiated a client can *detect* that loss: a gap
  between consecutive delivered offsets is a drop unless the batch's
  `skipped_before` (bit `0x0800`, see Event batch offsets) accounts for it. A
  client that did not negotiate `0x0800` also sees a gap at every
  generation-start record below a Raft shard's offset-rule marker, which is not a drop.

### Idempotent producers

A publish whose acknowledgement never arrived is ambiguous: the record may be
on the broker, and re-sending it would land it twice. `publish_idempotent`
removes the ambiguity. A producer takes an id from the broker
(`producer_init`), numbers its batches on each shard from zero, and sends the
number with each batch. The shard's leader knows, per producer, the next
sequence it expects and where the last 64 it appended landed:

| The batch's sequence is | The leader |
| --- | --- |
| the next expected | appends it, remembers it, answers `publish_ok` |
| one it remembers, with the same payloads | answers `publish_ok` and appends nothing: the same answer the first send got, including the `Quorum` wait on the same offsets |
| one it remembers, with different payloads | refuses with `sequence_reused` and appends nothing, for a client that offered `FEATURE_SEQUENCE_REUSED`; any other client gets `publish_ok` as for a re-send, and the batch is not written |
| past the next expected | refuses with `sequence_gap` naming the expected one; what was skipped is not here, and continuing would leave a hole the producer believes is filled |
| older than it remembers | refuses with `sequence_expired`; whether it was appended cannot be told |
| from a producer it does not know, and not zero | refuses with `unknown_producer`; there is nothing to check against, and the producer must start again under a new id |
| the rest of a batch it holds only the start of | appends the records it is missing, and answers with the whole batch's offsets; a batch whose start differs from what it holds is refused with `sequence_reused`, as above |

So a producer re-sends a batch it got no answer for under the *same* sequence,
never sends a different batch under that sequence, advances only on
`publish_ok`, and stops on any refusal but `not_leader`.

**A reused sequence is caught by a payload digest.** The leader keeps, with
each batch it remembers, a CRC-64 digest of the batch's payloads (on a durable
stream it is derived from the log, so it survives a restart and a failover;
see `docs/storage-format.md`). A batch under a remembered sequence whose
digest differs is not a re-send. A client that offered `FEATURE_SEQUENCE_REUSED`
is refused with `sequence_reused`; `FEATURE_SEQUENCE_REUSED` is in the baseline,
and the Rust client surfaces the refusal as `PublishRefused` with
`PublishRefusalReason::SequenceReused`. A client must never reuse a sequence
whose outcome it does not know. A batch held
without a digest, known only from a producer snapshot written before digests
were kept, is treated as matching. The Kafka listener does not check digests:
Kafka answers a duplicate sequence by its numbers alone and has no error for
"same sequence, different records".

**Only the leader takes them.** A `publish_idempotent` that arrives at a broker
that does not lead the shard is refused with `not_leader`, naming the leader
and where clients reach it, rather than forwarded: forwarded, one batch could
reach the leader from two ingress brokers with nothing to tell the second
from the first. A client sends it to the broker named.

**On a durable stream the sequences are in the log.** Each record of a
producer's batch is stored with the producer id and sequence, and replicated
with them, and a broker derives every producer's place from its own log. So a
leader promoted after a failover, the destination of a planned move, and a
leader that restarted all answer a re-send the way the leader that took it
would have, and the producer carries on. A batch whose leader stopped partway
through it is finished by the re-send rather than written twice.

A stream shard run by a Raft group keeps the same
contract. The producer id and sequence are in each record's entry, so every
member's log holds them and a leader elected later answers a re-send from its
own log. The batch is written exactly once.

On Raft, once the cluster finalizes `raft_batch_entries`, a batch is one log
entry: it is held whole or not at all, and a re-send is answered from it.
Until then a batch of several records is refused before anything is written,
so a leader change cannot leave part of one in the log. A re-send that matches
only part of a held batch is answered `sequence_expired`. See
`docs/per-shard-raft.md`, "Idempotent publishes" and "Batch entries".

A producer is known while any of its batches is in the log. One whose batches
retention has removed entirely is forgotten, as is the one whose newest batch
is oldest once a shard has more than 4096, and either answers
`unknown_producer`. After a leader change that now means the producer's history
is gone, not that the leader changed; whether the batch in flight landed cannot
be told, so the client reports it rather than starting again by itself.

**On an in-memory stream the sequences live in the leader's memory**, and a
new leader answers `unknown_producer`: such a stream loses its records with its
leader too.

The id is 64 random bits, chosen by the broker, so producers from different
brokers and across a restart cannot collide with each other's sequences.

### Pipelined publishes

A client that offers `FEATURE_PUBLISH_PIPELINE` in `auth` may be granted a
publish window, answered in `auth_ok`:

```json
{"type":"auth_ok","server_flags":2047,"server_features":196132,"publish_window":256}
```

The grant is two promises about every acked publish on that connection
(any binary frame with `FLAG_BINARY_PUBLISH_ACKED`, and every
`publish_idempotent`):

- **Answers keep request order per stream.** The broker holds an answer back
  until every publish the stream carried before it has been answered. Nothing
  else changes: each publish gets the answer it would have got, only later.
  Other responses on the stream (`cache_value`, `subscribed`, and so on) are
  not held back. A client that also negotiated
  [answers on completion](#answers-on-completion) keeps this order only among
  its idempotent publishes.
- **At most `publish_window` are unanswered per stream.** At that depth the
  broker stops reading that stream's publishes until one of its answers is
  written. Each stream has its own window, so a stream whose publishes wait
  on a stalled shard holds only its own slots, and the connection's other
  streams keep publishing. The Rust `Client` puts each shard on a
  stream of its own (see below), which makes that true per shard. A broker says so by advertising
  `FEATURE_STREAM_PUBLISH_WINDOW` with the grant. A broker that predates that
  bit counts the window across the whole connection, and a client must share
  one window between its streams there. A client that sends more is slowed by QUIC flow
  control, not refused; the frames wait in the transport rather than in the
  tenant's share of the publish queue, which is what keeps a pipelining client
  to its fair share.

Because the window is per stream, what one connection can have outstanding
grows with its streams: up to streams × `publish_window` unanswered publishes,
each a batch, rather than one `publish_window` for the whole connection. Two
limits bound it. QUIC caps a connection at 1024 concurrent streams each way,
and the broker admits at most `FELIX_BROKER_PUBLISH_CONN_INFLIGHT_BYTES`
(16 MiB) of one identity's publish payloads on a connection at a time, and
`FELIX_BROKER_PUBLISH_CONN_TOTAL_INFLIGHT_BYTES` across a connection that
authenticates several identities, so publishes past that wait in QUIC flow
control. A client should bound its own side the same
way: the Rust client counts every unanswered publish's bytes against one
`publish_inflight_bytes` budget (4 MiB by default) across all its streams.

`publish_window` is present only when the client offered the bit and the broker
grants it; a broker configured with `publish_window = 0`
(`FELIX_BROKER_PUBLISH_WINDOW=0`) neither advertises the bits nor grants a
window. A client reads a window without the bit as no window.

It is a feature bit rather than a frame flag because no payload changes shape:
the same frames go both ways, and only their timing and order differ.

#### Answers on completion

Request order has a cost. A publish to a shard stuck on a quorum wait holds
back the answers of every publish behind it on the stream, including publishes
to healthy shards that committed long ago. During a failover that turns one
stalled shard into timeouts for every shard sharing its stream.

Only an idempotent producer needs the order (see below). So a client may also
offer `FEATURE_PUBLISH_ANSWER_ON_COMPLETION` in the extended feature word, next
to `FEATURE_PUBLISH_PIPELINE`. A broker that grants a window and sees the bit
answers it back in `server_features_hi`, and from then on:

- **A plain acked publish is answered as soon as it completes.** That is every
  acked binary batch without `FLAG_BINARY_PUBLISH_IDEMPOTENT`. Its answer waits for no other.
- **An idempotent publish keeps request order** among the stream's other
  idempotent publishes: `publish_idempotent` and binary batches with
  `FLAG_BINARY_PUBLISH_IDEMPOTENT`. It never waits for a plain one.
- **The window is unchanged.** Every acked publish holds its slot until its
  answer is written, so a stalled shard still counts against the stream's
  `publish_window`.

Per-shard order does not depend on answer order: the broker commits each
shard's publishes in the order it read them from a stream. That holds for
plain and idempotent publishes mixed on one stream too. A client must match answers by
`request_id`, as it does without pipelining. A broker that does not answer the
bit keeps request order for every publish. Every 0.8 client offers it.

The Rust client offers the bit. When it is granted, the stream's writer keeps
writing new publishes while answers are outstanding and settles each answer as
it arrives, so a stalled publish does not stop the stream.

A broker that loses an answer it owes a pipelining stream would hold every
answer behind it forever. Every publish is answered within its enqueue wait
plus its ack wait, so a broker whose oldest held-back answer is overdue by
twice that closes the stream instead. On a stream that answers on completion
it watches the oldest unanswered publish of any kind, since a lost answer
there holds nothing back but keeps its window slot for good. Either way the
client sees the stream fail and every
unanswered publish on it as failed.

**One stream per shard.** Request order and the window are both per stream,
so shards that share a stream share a fate: a shard stuck on a quorum wait
holds back answers the others have committed (unless the broker answers on
completion), then fills the window and stops the stream. The Rust `Client` therefore sends each publish on a stream
that carries only its shard, opened on the shard's first publish on the same
connection. It can, because it computes the shard of every publish to pick
the owner: keyed, unkeyed (shard 0) and idempotent alike. Which shard stream
a keyed publish rides is worked out from the width the client connection
keeps for the stream, asked for (`StreamShards`) on its first keyed publish
to it, never from a caller's own idea of the shard, so every path through
one client (plain publishes, a `Client`, an idempotent producer) puts
a key on one writer. The width is kept until a publish is refused with
`not_found` or `stale_width`, or a later ask answers another. Until one is
learned, a keyed publish goes on shard 0's stream and declares one shard, so
the broker takes it only if shard 0 is where it belongs. Each shard stream is placed on the least-loaded connection, so
one hot stream's shards spread over the client's connections and the
broker's listeners. A client keeps at most `publish_shard_streams` such
streams per broker (4 by default). Shards past that share the pool's streams:
one of them for each stream when the broker has one listener, and one per
listener, taken in turn, when it has several. A shard never changes stream
while its writer lives, so its publishes stay in order. Nothing on the wire changes: the broker cannot tell these
streams from any other.

**Why the order matters to an idempotent producer.** With answers in request
order (which idempotent publishes keep with answers on completion too), the first failure a producer reads is the earliest one, never a
consequence of it: a batch refused with `sequence_gap` because the batch before
it failed is answered after that failure, not before. So a producer can keep
several batches unanswered and, when one fails, treat it and everything behind
it as in doubt and re-send them in order under the same sequences. The leader
answers the ones it already holds from memory and appends the rest. The Rust
client keeps at most 64 in flight, since the leader remembers 64 sequences per
producer and a re-send has to find its batch remembered.

## Protocol Flows (v1)

### 1) Publish/Subscribe flow (handshake + control + events)
```mermaid
sequenceDiagram
    participant Pub as Publisher
    participant SubA as Subscriber A
    participant SubB as Subscriber B
    participant B as Broker
    participant Q as Broker queue
    Note over Pub,B: QUIC connection + stream setup
    Pub->>B: ClientHello (QUIC/TLS)
    B-->>Pub: ServerHello + OK
    Pub->>B: Open control stream (bi)
    Pub->>B: binary publish batch
    B->>Q: enqueue publish
    alt ack = none
        Note over Pub,B: No ok frame is sent
    else ack = per_message|per_batch
        B-->>Pub: ok
    end
    Note over SubA,B: QUIC connection + stream setup
    SubA->>B: ClientHello (QUIC/TLS)
    B-->>SubA: ServerHello + OK
    SubA->>B: Open control stream (bi)
    SubA->>B: subscribe
    B-->>SubA: ok
    B-->>SubA: Open event stream (uni)
    Note over SubB,B: QUIC connection + stream setup
    SubB->>B: ClientHello (QUIC/TLS)
    B-->>SubB: ServerHello + OK
    SubB->>B: Open control stream (bi)
    SubB->>B: subscribe
    B-->>SubB: ok
    B-->>SubB: Open event stream (uni)
    loop stream events
        Q-->>B: dequeue publish
        B-->>SubA: event
        B-->>SubB: event
    end
```

### 2) Client wants to put/get data to/from cache (handshake + request/response)
```mermaid
sequenceDiagram
    participant C as Client
    participant B as Broker
    Note over C,B: QUIC connection + stream setup
    C->>B: ClientHello (QUIC/TLS)
    B-->>C: ServerHello + OK
    C->>B: Open cache stream (bi)
    C->>B: cache_put (request_id)
    B-->>C: ok (request_id)
    C->>B: cache_get (request_id)
    B-->>C: cache_value (request_id, value|null)
```

### 3) Client watches a cache key (establish + resume + live)
```mermaid
sequenceDiagram
    participant C as Client
    participant B as Broker
    participant L as Cache log
    Note over C,B: Authenticated control stream with FEATURE_CACHE_WATCH negotiated
    C->>B: cache_watch (key or prefix, from_offset? or retained?)
    Note over B: Register watcher first, which pins the live edge
    B->>L: read tail
    B-->>C: event_stream_hello (uni stream)
    B-->>C: cache_watch_started (resume_offset = tail, resnapshot?, retained_count?)
    alt from_offset still in the log
        B->>L: read [from_offset, tail)
        B-->>C: cache_event × n (replayed history, offsets ascending)
    else from_offset compacted away, or retained requested
        B-->>C: cache_event × n (current value per matching key)
    end
    Note over B,C: Live: queued changes below tail are duplicates and dropped by offset
    B-->>C: cache_event (offset ≥ resume_offset)
    opt watch falls behind
        B-->>C: cache_watch_lagged (resume_from)
        Note over C: Re-watch with from_offset = resume_from (gapless)
    end
```

## Binary PublishBatch
When `flags & 0x0001 != 0`, the frame payload is a binary publish batch:

```
u16 tenant_len
u8[tenant_len] tenant_id
u16 namespace_len
u8[namespace_len] namespace
u16 stream_len
u8[stream_len] stream
u32 count
repeated count times:
  u32 payload_len
  u8[payload_len] payload
```

This is the encoding for every client publish. There is no JSON form (see
[Publish and PublishBatch](#publish-and-publishbatch-retired)).

A publish to a durable stream takes one offset per record, and a Raft shard
takes at most 2,097,152 (2^21) records in one write. A batch with more is
refused with `invalid_request` (`fatal`) and nothing is written. Only empty
or very small records get there inside one frame. Send them as several
batches.

## Forwarded publish acks

A publish for a shard the receiving broker does not own is **forwarded** to the
owner and acknowledged once the owner has written it. That is correct, and it
used to be invisible, so a client kept publishing to the same entry broker
forever while every record was decrypted, re-encrypted and decrypted again on
the way. A perf session put the cost at roughly half the throughput per core:
~250 MB/s per busy vCPU direct against ~140 forwarded (#536).

When `flags & 0x0080 != 0` (always together with `0x0010`), the ack names the
owner, appended after the fields above:

```
u16 node_id_len
u8[node_id_len] node_id
u16 addr_len      (0 when the owner's client address is not published)
u8[addr_len] addr
u64 generation
```

The bit's **presence** is the signal that forwarding happened; the payload says
where to send instead. It is a hint and not a refusal: the publish already
succeeded, so a client that ignores it is exactly as correct as before, only as
slow. That is what makes it safe to add: nothing depends on the client acting
on it.

An empty `addr` decodes as *absent*, not as an empty address. It means the
cluster has not been told where clients reach that broker. It is the same gap
`NotLeader` has, with the same consequence: the client learns who owns the shard
but has nowhere to route to.

`generation` is the ownership generation the answer was true for, so a client
holding a cached owner can tell a newer answer from an older one rather than
letting two brokers mid-rebalance overwrite each other.

**Compatibility:** `0x0080` is only ever set for a client that advertised it in
`Auth.client_flags`. A client that did not would reject the whole frame (an
unknown flag bit is refused rather than masked off), and the frame it rejects
acknowledges a publish that *succeeded*. An ack with no owner is byte-identical
to one from before the bit existed.

The JSON `PublishOk` carries no owner. It has nowhere to put one without
changing a message every client parses.

## Binary keyed PublishBatch
When `flags & 0x0040 != 0` (always together with `0x0001`), the publish batch body
is prefixed with a routing key:

```
u16 key_len
u8[key_len] key
... then the Binary PublishBatch body exactly as above
```

The key decides the shard, and therefore which broker owns the batch. Every record
in a batch lands on that one shard: a batch is acknowledged as a unit, so splitting
it across shards would make it several batches. The broker uses the key only to pick
the shard, so a client batching records of several keys that hash to the same shard
may send them under any one of those keys.

An empty key is a key. It hashes to a shard like any other, and is not the same as
an unkeyed frame, which always resolves to shard 0.

With `0x0008` set as well, the correlation prefix comes first and the key prefix
follows it, so `request_id` stays readable at offset 0 whether or not a key follows.

**Compatibility:** `0x0040` was added after `0x0008`. A broker predating it matches
on `0x0001`, knows nothing of the key prefix, and would misparse `key_len` as
`tenant_len`. Clients therefore MUST NOT send `0x0040` unless the broker has
advertised it (see Capability negotiation below).

## Binary acked PublishBatch
When `flags & 0x0008 != 0` (always together with `0x0001`), the publish batch above
is prefixed with a correlation header:

```
u64 request_id
u8  ack_mode        1 = per_message, 2 = per_batch
... then the Binary PublishBatch body exactly as above
```

The prefix comes first so a receiver can read `request_id` without parsing the rest
of the frame; that is what lets the broker answer a malformed body with an error the
client can still correlate to its pending request.

`ack_mode` has no encoding for "none": an unacknowledged publish uses the plain
`0x0001` frame with no prefix, so each mode has exactly one representation on the
wire.

## Binary idempotent PublishBatch
When `flags & 0x0100 != 0` (always together with `0x0001` and `0x0008`), the batch
belongs to an idempotent producer, and its id and sequence follow the correlation
header:

```
u64 request_id
u8  ack_mode        always 2 (per_batch)
u64 producer_id
u64 sequence
... then the key prefix if 0x0040 is set, then the Binary PublishBatch body
```

It means the same as `publish_idempotent` and is answered the same way: JSON
`publish_ok`, `publish_error` or `publish_refused` on the same stream, so a refusal
keeps its typed reason. A frame with `0x0100` but not `0x0008` is refused.

**Compatibility:** clients MUST NOT send `0x0100` unless the broker advertised it.
A client talking to an older broker sends `publish_idempotent` instead.

## Binary PublishAck
When `flags & 0x0010 != 0`, the frame payload is a publish acknowledgement:

```
u8  status          0 = ok, 1 = error
u64 request_id
u16 message_len     0 when status = ok
u8[message_len] message   UTF-8, error text
```

With `0x0200` (`BINARY_PUBLISH_ACK_CODE`), set only on a failed ack and only for a
client that offered the bit in `client_flags`, the error's code follows the
message:

```
u16 code            see the table in Error codes
u8  retry           1 retry, 2 retry_after, 3 redirect, 4 outcome_unknown, 5 fatal
```

A code number the client does not know is kept as unknown and its retry class
still applies; a retry byte it does not know is read as `fatal`.

With `0x0400` (`BINARY_PUBLISH_ACK_DETAIL`) as well, set only alongside `0x0200`
and only for a client that offered it, the error's `detail` follows the code:

```
u16 reason_len      0 when there is no reason
u8[reason_len] reason     UTF-8, e.g. "moving" for shard_unavailable
u64 retry_after_ms  0 when the broker suggests no wait
```

It is `publish_error.detail` in binary: without it a binary publisher is told
`shard_unavailable` but not whether the shard is moving, fenced or still opening,
nor how long a move suggests waiting.

With `0x1000` (`BINARY_PUBLISH_ACK_OFFSET`), set only on a successful ack and only
for a client that offered the bit, the offset of the batch's first record comes
last, after the owner if `0x0080` is set too:

```
u64 offset
```

A batch's offsets are contiguous, so the record at index `i` is at `offset + i`.
On a Raft shard an idempotent or conditional batch of several records is one
entry and is never cut; until the cluster finalizes `raft_batch_entries` such a
batch is refused with nothing written. See `docs/per-shard-raft.md`,
"Idempotent publishes".

An ack carries an offset only if the broker sent it after the batch was
written. The broker leaves the bit off when it has no offset to give: the stream
is in memory and its shard is owned by this broker, so the batch was
acknowledged when it was queued, unless `FELIX_ACK_ON_COMMIT` is on or the
publish was admitted too close to the end of the shard's lease (see
`docs/semantics.md`). Every other acked publish is answered after the write and
carries its offset:

- on a durable stream, whatever `FELIX_ACK_ON_COMMIT` says;
- with `FELIX_ACK_ON_COMMIT` on, on any stream;
- on a `Quorum` stream, once a majority holds the batch, at the offset it was
  committed at;
- an idempotent batch; a duplicate is answered with the offset of the batch
  already in the log, which the log's producer marks keep;
- a forwarded batch, which the entry broker answers only once the owner has,
  with the offset the owner wrote it at (see `FORWARD_OFFSETS` in
  `docs/internal-protocol.md`).

So whether an ack has an offset depends on the stream and the broker. An
in-memory stream's publish comes back without an offset from the shard's owner
and with one through a broker that forwards it.

The broker never makes up an offset for a batch it has only queued. A queued
batch has no offset yet: offsets are taken when the batch is appended. And
until the write is durable, a crash can lose the batch and give its offsets to
a later record, so an early offset could end up naming a different record.
An offset in an ack is as durable as the write it reports. Under
`FELIX_DURABLE_FSYNC_MODE=on_commit` the record is on disk. Under the other
fsync modes a machine crash can still lose it, along with its offset.

The same offer adds `offset` to the JSON `publish_ok` that answers an idempotent publish, under the same rules:

```json
{"type":"publish_ok","request_id":7,"offset":42}
```

`0x1000` is in the baseline, so every client gets the `offset` when the ack is
sent after the write.

This is the response to a `0x0008` publish. It carries exactly the information the
JSON `publish_ok` / `publish_error` messages do, which answer `publish_idempotent`.

**Compatibility:** `0x0008` and `0x0010` were added after the initial v1 release. A
broker predating them matches on `0x0001`, does not know about the prefix, and would
misparse `request_id` as `tenant_len`. Clients therefore MUST NOT send `0x0008`
unless the broker has advertised it (see Capability negotiation below).

## Capability negotiation

Flag bits change how a payload is parsed, so a peer must never guess which ones the
other side understands. The supported set is exchanged on the `auth` handshake,
which is already the first round trip on every control stream and therefore costs
no extra latency.

A client includes its own set:

```json
{"type":"auth","tenant_id":"t1","token":"...","client_flags":25}
```

A broker replies with its own:

```json
{"type":"auth_ok","server_flags":25}
```

The client MUST use the advertised value to decide which encodings it may send, and
MUST NOT assume its own set is supported.

### 0.8 baseline

0.8 starts fresh and has no upgrade path from 0.7, so the bits that existed when
it was cut are not optional. Every 0.8 client offers all of them and every 0.8
broker advertises all of them. Neither side keeps a fallback for a peer that does
not. The lists are frozen: a bit added after 0.8 never joins them.

The client baseline:

- Flags: `BINARY_PUBLISH_BATCH`, `BINARY_EVENT_BATCH`, `BINARY_EVENT_BATCH_SHARED`,
  `BINARY_PUBLISH_ACKED`, `BINARY_PUBLISH_ACK`, `EVENT_BATCH_OFFSETS`,
  `BINARY_PUBLISH_KEYED`, `BINARY_PUBLISH_ACK_OWNER`, `BINARY_PUBLISH_IDEMPOTENT`,
  `BINARY_PUBLISH_ACK_CODE`, `BINARY_PUBLISH_ACK_DETAIL`, `EVENT_BATCH_SKIPPED` and
  `BINARY_PUBLISH_ACK_OFFSET`.
- Features: `TOPOLOGY`, `REDIRECT`, `CACHE_DELETE`, `CONSUMER_GROUP`,
  `GROUP_DEAD_LETTERS`, `STREAM_SHARDS`, `CACHE_WATCH`, `CACHE_WATCH_RETAINED`,
  `COUNTERS`, `IDEMPOTENT_PRODUCER`, `CACHE_SHARDS`, `ERROR_CODES`, `SHARD_MOVED`,
  `UNSUPPORTED`, `SEQUENCE_REUSED`, `PUBLISH_PIPELINE`, `ATOMIC_COMMIT`,
  `STREAM_PUBLISH_WINDOW`, `SHARD_OWNERS`, `GROUP_CONSUMER`, `SUBSCRIPTION_LAGGED`,
  `GROUP_SKIPPED`, `GROUP_ADMIN`, `CACHE_CONDITIONAL`, `GROUP_CLAIM_CONTROL`,
  `PUBLISH_CONDITIONAL`, `STREAM_READ` and `SUBSCRIBE_QUEUE`.
- Extended features, which ride behind the `EXTENDED` marker: `INSPECT`,
  `STREAM_DELETED`, `PUBLISH_WIDTH`, `EXPLICIT_SHARD`, `HEAD_TRIM`, `LEASE_TOKEN`,
  `PUBLISH_ANSWER_ON_COMPLETION`, `SUBSCRIBE_END` and `ACK_DURABILITY`.

Left out, because a client asks for them only when its application wants them:
`EVENT_BATCH_PUBLISHER`, `EVENT_BATCH_TIMESTAMPS`, `ACK_ON_COMMIT`,
`GROUP_PUBLISHER`, `RECORD_TIMESTAMPS` and the `RECORD_HEADERS` extension.

The broker baseline is every flag defined at 0.8 (the client flags plus
`EVENT_BATCH_PUBLISHER` and `EVENT_BATCH_TIMESTAMPS`), and these features,
whatever the broker is configured with: `CACHE_DELETE`, `STREAM_SHARDS`,
`IDEMPOTENT_PRODUCER`, `CACHE_SHARDS`, `ERROR_CODES`, `SHARD_MOVED`, `UNSUPPORTED`,
`SEQUENCE_REUSED`, `ATOMIC_COMMIT`, `SHARD_OWNERS`, `ACK_ON_COMMIT`,
`SUBSCRIPTION_LAGGED`, `CACHE_CONDITIONAL`, `RECORD_TIMESTAMPS`,
`PUBLISH_CONDITIONAL`, `STREAM_READ` and `SUBSCRIBE_QUEUE`, plus the extended
features `INSPECT`, `STREAM_DELETED`, `PUBLISH_WIDTH`, `EXPLICIT_SHARD`,
`HEAD_TRIM`, `SUBSCRIBE_END` and `ACK_DURABILITY`. Features that describe
something a broker may not have (a cluster, durable storage, a publish window, a
lease key) are not in it, and a client still checks each of those.

The broker baseline also has one extension bit, `EXT_PUBLISH_SHARD`. A 0.8
client offers it on every stream, and a 0.8 broker answers it in
`server_flags_ext` to every client that offers it. It is not in the client
baseline: a client that never names a shard costs the broker nothing.
`EXT_RECORD_HEADERS` is in neither, since a client asks for it only when its
application wants it and a broker answers it only when it reads headers.

A broker that gets an `auth` missing any baseline bit, or carrying no
`client_flags` at all, answers `error` with code `below_baseline` and closes the
stream. It does this before it checks the credential, so a client that is both
below the baseline and unauthorised hears about the baseline. The `message`
names the missing bits. A client that gets an `auth_ok` missing a broker baseline bit,
`EXT_PUBLISH_SHARD` included, or a plain `ok`, refuses the connection the same way.

`ORIGINAL_V1_FLAGS` is `0x0001 | 0x0002 | 0x0004`, the bits that existed before
negotiation. It stays frozen, and no longer stands for anything a peer can send: a
peer that does not negotiate is refused, so there is no silence to read.

Bits added after 0.8 negotiate as they always have. An unknown frame flag or
extension bit is still rejected, since masking it off would misparse the body, and
an unknown feature bit is ignored. A broker only gives a client a shape the client
offered, but for baseline bits that is every client.

What the baseline removed:

- The plain `ok` in answer to `auth`. A broker only sends `auth_ok`.
- The JSON `publish` and `publish_batch` messages. Every publish goes out as its
  binary frame.
- The client's check that a broker answered `EXT_PUBLISH_SHARD` before it
  sends a named-shard publish. A broker that does not is refused at `auth_ok`.
- Per-bit stripping on the broker: error codes, `detail`, retry classes, publish
  ack offsets and trim headers are always sent, and a binary ack always carries
  its code, detail and offset.
- Sending `not_leader` as an `error` to a QUIC client. It always gets the
  redirect message.
- Answers in request order for a plain publish on a pipelining stream. Answers
  come on completion, and only idempotent publishes keep request order among
  themselves.

## Feature negotiation

A *feature* bit says a request exists. A *flag* bit says how a payload is laid
out. They are numbered in separate spaces and MUST NOT be mixed: a feature never
appears on a frame, and offering one as a frame flag would have a client claim it
can receive a shape it has no decoder for.

Features are advertised in the same handshake, in an optional field:

```json
{"type":"auth_ok","server_flags":63,"server_features":1}
```

| Bit | Name | Meaning |
| --- | --- | --- |
| `0x0001` | `FEATURE_TOPOLOGY` | The broker answers `topology` |
| `0x0002` | `FEATURE_REDIRECT` | The peer understands `not_leader` |
| `0x0004` | `FEATURE_CACHE_DELETE` | The broker accepts `cache_delete` |
| `0x0008` | `FEATURE_CONSUMER_GROUP` | The broker serves `group_poll`, `group_ack`, `group_nack` |
| `0x0010` | `FEATURE_GROUP_DEAD_LETTERS` | The broker serves `group_dead_letters`, `group_discard`, `group_redrive` |
| `0x0020` | `FEATURE_STREAM_SHARDS` | The broker answers `stream_shards` |
| `0x0040` | `FEATURE_CACHE_WATCH` | The broker accepts `cache_watch` |
| `0x0080` | `FEATURE_CACHE_WATCH_RETAINED` | The broker serves `retained` delivery on a `cache_watch` |
| `0x0100` | `FEATURE_COUNTERS` | The broker serves `counter_add` and `counter_get` |
| `0x0200` | `FEATURE_IDEMPOTENT_PRODUCER` | The broker serves `producer_init` and `publish_idempotent`, and answers the latter's refusals as `publish_refused` |
| `0x0400` | `FEATURE_CACHE_SHARDS` | The broker answers `cache_shards` |
| `0x0800` | `FEATURE_ERROR_CODES` | The client reads `code`, `retry` and `detail` on `error` and `publish_error` |
| `0x1000` | `FEATURE_SHARD_MOVED` | The client reads `shard_moved` at the end of an event stream |
| `0x2000` | `FEATURE_UNSUPPORTED` | The peer answers an unknown request with `unsupported` (see below) |
| `0x4000` | `FEATURE_SEQUENCE_REUSED` | The client reads `publish_refused` with `sequence_reused`; see [idempotent producers](#idempotent-producers) |
| `0x8000` | `FEATURE_PUBLISH_PIPELINE` | The client pipelines acked publishes; the broker grants a `publish_window` and answers each stream's publishes in request order. See [pipelined publishes](#pipelined-publishes) |
| `0x1_0000` | `FEATURE_ATOMIC_COMMIT` | The broker accepts `commit` and `state_get`. See [atomic commits](atomic-commit.md) |
| `0x2_0000` | `FEATURE_STREAM_PUBLISH_WINDOW` | The broker's `publish_window` is per stream, so each pipelining stream has its own. See [pipelined publishes](#pipelined-publishes) |
| `0x4_0000` | `FEATURE_SHARD_OWNERS` | The broker answers `shard_owners` |
| `0x8_0000` | `FEATURE_ACK_ON_COMMIT` | Offered by a client that wants this connection's acked publishes answered after the write, with their offsets, as a broker with `FELIX_ACK_ON_COMMIT=true` does for every client, and a durable stream does by default. Advertised by a broker that honours it. A client offers it only when asked to (`ClientConfig::ack_on_commit`) |
| `0x10_0000` | `FEATURE_GROUP_CONSUMER` | The broker records which member holds each claim when `group_poll` names a `consumer`, scoped to the principal, and on a connection's first `reclaim` hands that member's claims from older connections back to it first. See [GroupPoll](#grouppoll) |
| `0x20_0000` | `FEATURE_SUBSCRIPTION_LAGGED` | The client reads `subscription_lagged`, and the broker ends a durable-stream subscription at its first queue drop with it. An in-memory subscription needs `FEATURE_SUBSCRIPTION_DROPPED` |
| `0x40_0000` | `FEATURE_GROUP_SKIPPED` | Offered by a client that reads `skipped_before` on a `GroupRecord`. Advertised by a broker with consumer groups. The field is sent only to a client that offered it |
| `0x80_0000` | `FEATURE_GROUP_PUBLISHER` | Offered by a client that reads `publisher` on a `GroupRecord`. Advertised by a broker with consumer groups. The field is sent only to a client that offered it. See [Event batch publisher](#event-batch-publisher) |
| `0x100_0000` | `FEATURE_GROUP_ADMIN` | The broker serves `group_seek`, `group_describe`, `group_delete` and `group_configure`. See [GroupSeek](#groupseek--groupdescribe--groupdelete) and [GroupConfigure](#groupconfigure) |
| `0x200_0000` | `FEATURE_CACHE_CONDITIONAL` | The broker accepts `cache_put_if` and `cache_delete_if`. Offered by a client that reads `version` on a `cache_value`; the field is sent only to a client that offered it. See [CachePutIf](#cacheputif) |
| `0x400_0000` | `FEATURE_RECORD_TIMESTAMPS` | The broker answers `offset_for_time`. Offered by a client that reads `timestamp_micros` on a `GroupRecord`; the field is sent only to a client that offered it. See [Event batch timestamps](#event-batch-timestamps) |
| `0x800_0000` | `FEATURE_GROUP_CLAIM_CONTROL` | The broker serves `group_extend` and `group_dead_letter`, and honours `delay_ms` and `attempts` on `group_nack` and `visibility_ms` on `group_poll`. See [GroupExtend](#groupextend--groupextended) |
| `0x1000_0000` | `FEATURE_PUBLISH_CONDITIONAL` | The broker serves `publish_if` and honours `expected_offset` on `commit`, refusing a write whose expected offset is not the shard's next with `publish_refused` and `offset_mismatch`. See [PublishIf](#publishif) |
| `0x2000_0000` | `FEATURE_STREAM_READ` | The broker answers `stream_read` with `stream_records`: a bounded page of a durable stream shard, read without subscribing. See [StreamRead](#streamread) |
| `0x4000_0000` | `FEATURE_SUBSCRIBE_QUEUE` | The broker honours `queue_capacity` on `subscribe` and echoes the granted value on `subscribed`. See [Subscribe](#subscribe) |

Bits in the extended word (see [Extended feature word](#extended-feature-word)):

| Bit (`_hi` word) | Name | Meaning |
|---|---|---|
| `0x1` | `FEATURE_INSPECT` | The broker answers `shard_inspect` with `shard_inspect_info` and `subscriptions_list` with `subscriptions_list_info`, for a token holding `node.view:cluster:*`. See [ShardInspect](#shardinspect) and [SubscriptionsList](#subscriptionslist) |
| `0x2` | `FEATURE_STREAM_DELETED` | The client reads `stream_deleted` at the end of an event stream. See [StreamDeleted](#streamdeleted-server---client) |
| `0x4` | `FEATURE_PUBLISH_WIDTH` | The broker takes `publish_width` and refuses a keyed batch routed by a width the stream does not have with `stale_width`. See [PublishWidth](#publishwidth) |
| `0x8` | `FEATURE_EXPLICIT_SHARD` | The broker honours `shard` on `publish_idempotent`, `publish_if`, `commit` and `state_get`. See [Named shards](#named-shards) |
| `0x10` | `FEATURE_HEAD_TRIM` | From a broker: it answers `trim_before`, though it refuses every trim with `feature_not_enabled` until its fleet finalizes `head_trim`. From a client: it reads `trim_headers` on `subscribe_cursor_error`. See [TrimBefore](#trimbefore) |
| `0x20` | `FEATURE_LEASE_TOKEN` | The broker mints a lease token on a `cache_put_if` with `lease_token: true`. Advertised only by a broker configured with a lease key (`FELIX_LEASE_TOKEN_KEY_FILE`). See [CachePutIf](#cacheputif) |
| `0x40` | `FEATURE_PUBLISH_ANSWER_ON_COMPLETION` | Offered by a client with `FEATURE_PUBLISH_PIPELINE`, answered by a broker that grants it a window: plain acked publishes are answered as they complete, and only idempotent ones keep request order. See [answers on completion](#answers-on-completion) |
| `0x80` | `FEATURE_SUBSCRIBE_END` | The broker honours `end` on `subscribe` and finishes such a subscription with `subscription_ended`. See [Subscribe](#subscribe) |
| `0x100` | `FEATURE_ACK_DURABILITY` | Offered by a client and advertised by a broker: `stream_shards_view` says what an acknowledged publish to the stream means. See [AckDurability](#ackdurability) |
| `0x200` | `FEATURE_LEADER_CLAIMS` | Offered by a client and advertised by a broker: a consumer group this client creates on a Raft shard holds `leader` claims. A group created by a client without it is `durable`. Not in the 0.8 baseline. See [GroupConfigure](#groupconfigure) |
| `0x400` | `FEATURE_SUBSCRIPTION_DROPPED` | Offered by a client and advertised by a broker: an in-memory stream subscription ends at its first dropped batch with `subscription_dropped`. Not in the 0.8 baseline. See [SubscriptionDropped](#subscriptiondropped-server---client) |

Features are advertised in **both** directions. A client offers its own in the
`auth` it already sends:

```json
{"type":"auth","tenant_id":"t1","token":"...","client_flags":63,"client_features":3}
```

The client's set matters for exactly the same reason as the broker's: a broker
must not send a client a message type it cannot decode. `not_leader` travels
broker to client, so the broker sends it only to a client that offered
`FEATURE_REDIRECT`, and answers everyone else with an ordinary `error`.

`FEATURE_CACHE_DELETE` runs the other way, because `cache_delete` is a request:
a client sends it only to a broker that advertised the bit. So does
`FEATURE_ATOMIC_COMMIT`, which is a feature bit and not a frame flag for the
same reason: `commit` is a new request in the JSON codec, and no existing
frame changes shape, so a peer that never sends one exchanges byte-identical
frames with a broker that has it. Getting that
backwards is worse than a refused request: an unrecognised message type ends
the broker's control loop, so probing costs the connection.

Note which features depend on what. `FEATURE_TOPOLOGY` and `FEATURE_REDIRECT`
describe a cluster, so a standalone broker advertises neither.
`FEATURE_CACHE_DELETE` works the same on one node as on twenty, and is
advertised by both, as are `FEATURE_STREAM_SHARDS` and `FEATURE_CACHE_SHARDS`;
a standalone broker has one shard per stream and per cache and can say so. `FEATURE_CONSUMER_GROUP`, `FEATURE_GROUP_DEAD_LETTERS`, `FEATURE_GROUP_ADMIN` and `FEATURE_GROUP_CLAIM_CONTROL` depend on durable
storage rather than on clustering: without it a group's position is lost on
every restart, so a broker with none offers none of them. `FEATURE_CACHE_WATCH`
depends on the cache being log-backed, for the same shape of reason: a watch's
contract (resume, duplicate detection, the lag signal) is built on log
offsets, and a broker whose cache is the in-memory fallback has none to offer.
`FEATURE_CACHE_WATCH_RETAINED` travels with it, and is a bit of its own for
the reason the dead-letter bit is not folded into the consumer-group bit: a
broker built when the watch bit meant live-and-resume only would ignore the
request's `retained` field and serve a live-only watch. That is silent misdelivery,
which is worse than the refused request a missing bit produces.
`FEATURE_COUNTERS` depends on durable storage, like the group features: a
counter is a fold over a log, and a sum that any restart resets is worse than
refusing to count at all.

They are two bits rather than one because a bit says which requests exist, and
widening what an existing bit promises is the one change that cannot be made
safely: a broker built when `FEATURE_CONSUMER_GROUP` meant only poll, ack and
nack would advertise it and then meet a request it has no arm for.

An absent `server_features` or `client_features` means that peer implements
none. This is not a
formality. An unrecognised message `type` is a **fatal** protocol error to the
broker's control loop (it closes the connection rather than answering), so a
client MUST NOT send a featured request speculatively to find out whether it is
supported. Silence means no.

A broker advertises a feature only when it can actually answer it. A broker with
no cluster behind it has no topology to report, and advertises `0`.

### Extended feature word

The feature set is a `u32`. Its last bit, `0x8000_0000` (`FEATURE_EXTENDED`),
is not a feature: it says a second word follows. Features past the first word travel in `client_features_hi` on `auth`
and `server_features_hi` on `auth_ok`, both `u32`, bit 0 of the second word
being bit 32 of the set:

```json
{"type":"auth","tenant_id":"t1","token":"...","client_flags":25,"client_features":2147483649,"client_features_hi":1}
{"type":"auth_ok","server_flags":25,"server_features":2147483649,"server_features_hi":1}
```

The rules:

- A peer sets `FEATURE_EXTENDED` and sends its `_hi` word only when that word
  is non-zero. A client offers every extended bit it knows, so setting the
  marker also says it reads `server_features_hi`.
- A broker sends `server_features_hi`, with `FEATURE_EXTENDED` in
  `server_features`, only to a client that set `FEATURE_EXTENDED`, and only
  when it serves an extended feature.
- A reader counts a `_hi` word only when the first word carries
  `FEATURE_EXTENDED`. Absent means none, as for the first word.

So a peer that knows no extended feature exchanges the frames it always did.
A second field, rather than a wider `client_features`, is what keeps an old
broker working: it decodes the field as a `u32`, and a value past `2^32 - 1`
would fail the whole `auth`, which a client cannot avoid because it does not
know the broker's age until the answer comes back. An unknown field it simply
ignores.

`FEATURE_INSPECT` is the first feature in the second word,
`FEATURE_STREAM_DELETED` the second, `FEATURE_PUBLISH_WIDTH` the third,
`FEATURE_EXPLICIT_SHARD` the fourth, `FEATURE_HEAD_TRIM` the fifth,
`FEATURE_LEASE_TOKEN` the sixth, `FEATURE_PUBLISH_ANSWER_ON_COMPLETION` the
seventh, `FEATURE_SUBSCRIBE_END` the eighth, `FEATURE_ACK_DURABILITY` the ninth,
`FEATURE_LEADER_CLAIMS` the tenth and `FEATURE_SUBSCRIPTION_DROPPED` the
eleventh. The Rust constants are
`FEATURE_EXTENDED` and `KNOWN_FEATURES_HI` in `felix-wire`, with
`offer_features`, `answer_features` and `peer_features_hi` applying the rules
above.

## Error codes

Every client gets a typed `code` and a `retry` class on every `error` and
`publish_error` the broker sends it, and on a failed binary ack, with the
`detail` there too. `FEATURE_ERROR_CODES`, `BINARY_PUBLISH_ACK_CODE` and
`BINARY_PUBLISH_ACK_DETAIL` are part of the [0.8 baseline](#08-baseline). That
includes a refused `auth`.

Some refusals end the stream, such as a forbidden request or a cache request
naming a cache the broker does not have. The broker writes the `error` before
it finishes the stream, so a client reading the stream gets the error and then
the end. A stream that ends with no answer is a broker that went away, not a
refusal.

The code says what happened; the retry class says what the client may do. They
travel separately so that a code the client does not know is still actionable:
unlike an unknown frame flag, an unknown code MUST NOT fail the frame. A client
keeps it as an unknown code and follows its retry class. An unknown retry class
is read as `fatal`, the one reading that cannot duplicate a write.

| Retry class | Meaning |
| --- | --- |
| `retry` | Nothing was applied; sending the request again is safe. |
| `retry_after` | Nothing was applied; wait before sending again. `detail.retry_after_ms`, when present, says how long. |
| `redirect` | Nothing was applied; send it to the broker that owns the shard. |
| `outcome_unknown` | It may have been applied. Only an idempotent request is safe to send again. |
| `fatal` | Sending it again will fail the same way. |

The retry class in the table is the one the broker sends unless noted; a broker
may send a different class for a particular failure when it knows better, and a
client MUST act on the class it received, not on this table.

| Code | Retry class | Number | Meaning | When sent |
| --- | --- | --- | --- | --- |
| `unauthenticated` | `fatal` | 1 | The stream has not authenticated, or the credential was refused. | A request before `auth`; a token that does not verify. |
| `forbidden` | `fatal` | 2 | The credential does not grant this operation. | A missing permission, or a tenant other than the token's. Also a forward the owner refused on the client's credential. |
| `not_found` | `retry_after` | 3 | The tenant, namespace, stream or cache does not exist on this broker. | An unknown stream or cache. Retryable because a broker learns streams from the control plane, and one promoted a moment ago says "not found" for a stream it is about to serve. A publish refused for any other reason keeps that reason's own code and text: an unservable shard is `shard_unavailable`, never "stream not found". |
| `invalid_request` | `fatal` | 4 | The request can never succeed as sent. | A malformed frame or batch, unknown frame flags, a missing `request_id`, a second `auth`, a bad watch filter or shard. A `trim_before` past its own record (`detail.reason` = `trim_past_tail`) or on an in-memory stream (`not_durable`). |
| `shard_unavailable` | `retry` | 5 | Nobody can serve the shard right now. `detail.reason` says why: `not_assigned`, `owner_unavailable`, `not_ready`, `stale`, `fenced`, `moving` or `region_not_routable`. | The shard is unassigned, its owner unreachable, still opening, or the routing view is behind; `not_ready` also when a storage error stopped this broker's Raft copy of the shard, and the message says so without the error itself; `fenced` when this broker's lease lapsed, the owner's epoch was superseded, or the shard stopped serving here between admitting a write and claiming its place in the log (nothing was written). `moving` when the shard's owner has released it for a move and the successor is not serving yet; `detail.retry_after_ms` then suggests when to try again. `region_not_routable` when the leader is in a region this broker has no `FELIX_REGION_BRIDGES` bridge to, so it will not forward there; a client routing to the leader directly is not refused. An older client sees the reason as text and treats the error like any other `shard_unavailable`. |
| `not_leader` | `redirect` | 6 | Another broker owns the shard. | Only where the `not_leader` message cannot be sent: to a client without `FEATURE_REDIRECT`, or a publish this broker cannot forward. |
| `quorum_timeout` | `outcome_unknown` | 7 | A majority did not confirm the batch in time. The leader may have written it, and it may survive. | A write to a `Quorum` stream or cache, or a consumer-group write on a Raft shard, the engine took and did not see commit. |
| `leadership_lost` | `outcome_unknown` | 8 | Leadership moved after the leader wrote the batch and before a majority held it. | A write to a `Quorum` stream or cache during a move, or a Raft consumer-group write whose leader stopped or was deposed after it queued the write. |
| `unacknowledged` | `outcome_unknown` | 9 | The broker stopped waiting for the write's outcome. | A forwarded batch whose answer never came, including one in flight when the forwarding broker shut down; a cache write forwarded to its Raft leader that lost leadership before the write committed; a commit that outlasted the ack wait; a publish whose shard's log was reset (the broker became a follower, or the log was rebuilt) while it waited behind earlier publishes. That publish reached no reader or subscriber. A `trim_before` that waited 30 s for its commit (`detail.reason` = `trim_timed_out`); it may still land. |
| `overloaded` | `retry_after` | 10 | The broker is shedding load. | A full ingress queue or ack path, or a full disk under durable storage, where nothing was written. Sent as `outcome_unknown` when the batch was already queued before the broker ran out of room to track its ack. With `detail.reason = "publish_queue_full"` when the broker's publish queue had no room for the publish's tenant (`FELIX_BROKER_PUB_QUEUE_DEPTH`); nothing was queued, the message still reads "publish queue full", and `detail.retry_after_ms` suggests a short wait. No new code or flag: a client that predates the reason retries it like any other `overloaded`. With `detail.reason = "tenant_quota"` when the publish's tenant is over its publish quota (`FELIX_TENANT_PUBLISH_*`); nothing was queued, and `detail.retry_after_ms` says when the tenant is back under. An older client sees the reason as text and backs off as for any other overload. |
| `limit_exceeded` | `fatal` | 11 | The request exceeds a configured limit. | Too many subscriptions on one connection. With `detail.reason` = `frame_too_large` and `detail.limit_bytes`, a frame on a control stream whose header declares more than the frame limit (`FELIX_MAX_FRAME_BYTES`), once the stream has authenticated. The frame is not read and nothing was applied; the broker sends an `error` and closes that stream, since it is no longer on a frame boundary. Other streams of the connection go on. No request id: the frame's body was never read. No new code: a client that predates the reason sees `limit_exceeded`. A stream that has not authenticated (`FELIX_PREAUTH_MAX_FRAME_BYTES`) and an ingress-only publish stream are closed without an answer. With `detail.reason` = `cache_full`, a cache put or counter add on a Raft cache shard whose values and counters are at their bound; nothing was written, and the same write fails the same way until deletes or expiries of values free room. Counters are never freed: no command removes one yet ([#3243](https://github.com/GetFelix/felix/issues/3243)). Deletes and gets still work. No new code: a client that predates the reason sees `limit_exceeded` and does not retry. |
| `draining` | `retry` | 12 | The broker is shutting down and takes no new work. | In answer to `auth` on a control stream opened while the connection drains. Connect to another broker. |
| `internal` | `outcome_unknown` | 13 | Something failed inside the broker. | Anything not covered above. Sent as `retry` for reads and failures before any write, `fatal` for configuration the request cannot change. |
| `storage` | `outcome_unknown` | 14 | The storage layer failed. | A durable write, a group's state, or a cache log that could not be read. A cache write forwarded to its Raft leader that did not commit in time: it may still land, so it is not retried. `retry` for reads. |
| `stale_claim` | `fatal` | 15 | The group has no claim on this offset for the request to settle. Nothing was applied; the record will be delivered again. | A `group_ack` or `group_nack` for an offset the log holds that was written after the group's in-flight state was last rebuilt and not yet handed out. Also a `group_ack` of a dead letter, and a `group_ack`, `group_nack` or `group_extend` whose claim no longer stands: it lapsed, or a `group_seek` voided it. Also, on a Raft shard, a `group_ack` of a redriven record that nobody was handed since the redrive. Sending the request again cannot succeed, and once the record goes out again a resent ack would settle the new holder's claim. Earlier brokers sent the first case as `retry`; the Rust client and the clients built on it already treated it as `fatal`. |
| `revoked` | `fatal` | 16 | The credential was revoked: its principal, or the actor of a delegated token, was revoked after the token was issued. Also sent when the credential expired: the token's `exp` (plus its leeway) or the client certificate's `notAfter` passed. | In answer to `auth` with such a token. Also as the last frame of an open stream when the revocation reaches the broker or the credential expires: an `error` on a control stream, which is then closed, and on the event stream of a subscription or cache watch. A token minted after the revocation may still be accepted, so a client with a token provider can authenticate again. A client that does not know the code sees an unknown code with `fatal`; a client without `FEATURE_ERROR_CODES` gets the `error` with the text `credential revoked`. |
| `stale_width` | `retry` | 17 | The keyed batch was routed by a width the stream does not have on this broker. Nothing was written. | A keyed batch to the stream named by the client's last `publish_width` on that control stream, when the width or mapping it names differs from the broker's routing snapshot: the stream was most likely deleted and created again. Ask `stream_shards` again before retrying. Only a client that sent `publish_width` can get it. |
| `feature_not_enabled` | `fatal` | 18 | The request needs a fleet feature that has not been finalized. `detail.reason` names it. Nothing was applied. | A `trim_before` before the fleet finalizes `head_trim`, or `raft_head_trim` for a shard on Raft (`detail.reason` = `head_trim` for both). It keeps failing until an operator finalizes the feature. Only a client that offered `FEATURE_HEAD_TRIM` can get it. Also, with `detail.reason` = `record_headers`, a publish that carries record headers to a single broker whose `FELIX_RECORD_HEADERS` switch is off, or that is forwarded to an owner that predates headers or has not yet seen the finalize, or, for a shard on Raft, before the fleet finalizes `raft_record_headers`: [what the broker does with headers](#what-the-broker-does-with-headers). |
| `stream_has_commits` | `fatal` | 19 | The stream holds atomic commits, whose state lives in the records a trim would remove. Nothing was written. | A `trim_before` on such a stream, or while a commit is in flight. Permanent once a commit has landed; if none has, try again after the one in flight is answered. Only a client that offered `FEATURE_HEAD_TRIM` can get it. |
| `below_baseline` | `fatal` | 20 | The `auth` did not offer the whole [0.8 baseline](#08-baseline). Nothing was applied and the stream is closed. | An `auth` missing a baseline flag or feature, or carrying no `client_flags`. Sent before the credential is checked. The `message` names the missing bits. |
| `stale_identity` | `fatal` | 21 | The cache or group the request expected was deleted, and the one here now was created after it. Nothing was applied. | Not sent yet. It answers a [binary operation](#binary-operations) that carries an expected identity. |

`Number` is the `u16` the binary ack carries. `0` is never sent.

A publish that reaches a broker while an in-memory shard is moving, between
its owner's release and its successor taking over, is answered with
`shard_unavailable` / `moving` and nothing is written. The `message` names the
stream and the reason, such as `publish to t1/ns/orders refused: shard is
moving to another broker`, and the client retries; once the routes name the
successor the retry goes there. `Connection::publisher` and the streaming
publishers do not retry for you, because a resend would reorder the stream, so
they return the refusal. `Client` retries it. MQTT and Kafka reach only durable
streams, so a move of an in-memory shard is seen only by QUIC clients, which
retry `moving`. A write that reaches the new owner while it is still
opening the shard is refused as `not_ready` the same way. A
consumer-group operation, once the move cuts over, is answered with
`NotLeader` naming the new owner (an error with code
`not_leader` to a client without `FEATURE_REDIRECT`), because group operations
are served only by the shard's leader and never forwarded. A group poll that
is waiting for records when its shard moves away answers with no records.

`quorum_timeout`, `leadership_lost` and `unacknowledged` are what separate "the
broker refused this" from "the broker cannot say": a client resending a
non-idempotent publish after one of them may write it twice. An idempotent
producer can resend safely, which is what it is for.

On a Raft shard, a publish the leader refuses before writing any of it (its
lease lapsed, or it no longer leads the term the publish was admitted at) is
answered at once with `shard_unavailable` and reason `not_ready`, even while an
earlier publish on the shard is still waiting for its commit. Nothing of it
was written and it holds no offset, so sending it again cannot write it twice,
and the re-send lands after the earlier publish if that one survives.

A forwarded write that the owner refused because its epoch was fenced reaches
the client as `shard_unavailable` with reason `not_ready`, not `fenced`: the
broker-to-broker answer does not say which. The class, `retry`, is the same.

How the Rust `Client` acts on each class, including what it does with a
peer that sends no code, is in `docs/multi-node-client.md` under "Retries".

## Not-leader redirects

A subscribe for a shard the broker does not own is answered with `not_leader`,
naming the broker that does. So is every consumer-group request (`group_poll`,
`group_ack`, `group_nack`, `group_dead_letters`, `group_discard`,
`group_redrive`, `group_seek`, `group_describe`, `group_delete`,
`group_configure`, `group_extend` and `group_dead_letter`), since only
the shard's leader holds its groups. The answer carries no `request_id`, and
neither does an `error`. A client that may have several group requests
unanswered sends each on its own stream, so an answer can only be for the one
request there. The stream can carry the next request once the last is answered.
The Rust client keeps its group streams open for that, and closes one after an
`error`.

```json
{"type":"not_leader","node_id":"broker-b","addr":"10.0.0.5:5000","generation":7}
```

`addr` is the owner's **client-facing** listener, and is omitted when the
cluster has not been told one. It is given for a draining owner too: a broker
being drained is left out of `topology`, which lists where new clients should
connect, but it still leads the shards it has not handed off, and a redirect to
one of those has to say where it is. The same holds for the owner hint on a
forwarded publish's ack: a client is then given the owner's name alone,
which is still usable if it knows that broker from `topology`. Dialling the
broker-internal listener instead would be refused, so no address is better than
the wrong one.

`generation` is the assignment epoch the answer describes. A client holding a
newer one has already moved on and should ignore the redirect.

Only a client that offered `FEATURE_REDIRECT` receives `not_leader`. One that
did not gets the `error` it always did, naming the owner in prose.

A client following a redirect MUST bound its hops. A cluster mid-rebalance can
name an owner that names another, and two brokers that disagree would otherwise
bounce a client between them indefinitely. The Rust `Client` caps this at
three hops and refuses to visit the same broker twice within one attempt. It
follows redirects for subscribes, cache watches and every group request; the
Python, TypeScript, C and C# clients' group calls go through it. The single-broker Rust
`Connection` returns the redirect as `NotLeaderError` and does not follow it.

**Publish is forwarded, not redirected.** The two paths made opposite
choices deliberately: `docs/subscribe-routing.md` records the measurements
behind redirecting subscribes, and `docs/internal-protocol.md` the forwarding
of publishes. A client should not expect `not_leader` in answer to a publish.

## Shard moves

A broker that stops serving a shard, because a rebalance or a drain moved it,
ends every subscription and cache watch it was serving on that shard. It waits
(briefly) for the writes already inside the shard's write fence to land and fan
out, so each reader first receives everything this broker committed. To a client
that offered `FEATURE_SHARD_MOVED` it then sends `shard_moved` and finishes the
stream. A subscribe or cache watch that reaches it after that, while its
routes have not yet caught up, is answered `shard_unavailable` with reason
`moving` rather than registered, since nothing would end it.

The same holds for a lease lapse and a deposal, which end a shard's readers
the same way with no owner named, and for a broker that closes a shard it no
longer has any role in while a reader is still attached, which names the
shard's current leader. The broker checks whether it still serves
the shard again after registering the new reader, so a reader admitted just
before one of these endings, and registered just after it, is refused
(`shard_unavailable`, reason `fenced` for a lapse or `moving` for the rest)
instead of being left with a feed nothing will write to or end.

- `resume_from` is the first offset this broker did not offer the reader. For a
  stream subscription every record below it was sent to the subscriber or dropped
  by the subscriber's own queue, and none at or above it was. It is the stream's
  position, not the subscriber's: a queue that dropped records does not move it.
  On a `Quorum` stream a batch this broker holds for the committed mark was not
  offered, so `resume_from` is at or below it: the batch is on disk and the next
  leader can still commit it.
  Absent for an in-memory stream, whose sequence means nothing on another broker,
  and when a Raft leader that was deposed, or a member that knows no leader, ends
  its readers: its log past what they were offered may be cut by the next
  leader, so the reader resumes after the last offset it saw, or where it
  started if it saw none.
  For a cache watch it is the shard log's tail, and absent if writes were still
  in flight when the watch ended; resume after the last offset seen then.
- `node_id` and `addr` name the broker taking the shard, when this one knows:
  the successor while the move is in progress, the new leader after. They are a
  hint. The shard may not be served there yet (the frame goes out at the fence,
  before the cut-over), or may have moved again, and a subscribe there is then
  answered like any other: `not_leader`, or `shard_unavailable` to retry.
- `generation` is the assignment generation that moved the shard.

A client resumes a durable subscription at `max(last delivered offset + 1,
resume_from)`. The `max` matters in both directions. A record fanned out just
before the move can still reach the subscriber, so the last offset it saw may be
past `resume_from`; and records its queue dropped stay dropped, exactly as they
would have without the move. Resumed that way, nothing is repeated and nothing
is skipped that the subscriber would otherwise have received.

A leader that loses a shard usually stays one of its replicas, and the new
leader starts shipping to it at once. Those records can reach its log before it
has ended its readers. It then ends them right away, as for a move to the
leader its log accepted, with `resume_from` below the records it never offered.
The same goes for a rebuild the new leader asks of it.

A subscription still reading its history from disk on a `Quorum` stream, or
on any Raft shard, waits at the committed mark. If the broker stops serving the
shard before the mark reaches the end of that history, the event stream ends
with `shard_moved` with no `resume_from` and no owner, as a deposed leader's
does. On a Raft shard the same happens when a page of the history is refused
its read index (the member lost its leader, or the leader has not opened its
term). The records sent before it are a prefix of the history, never all of
it: a clean end would read as the whole history and the reader would skip the
rest. The client then resumes after the last record it received, or where it
asked to start if it received none, on whichever broker serves the shard.

The broker does not reset the stream for this. A reset discards everything the
client has not read yet, `event_stream_hello` included, and a stream without
its hello cannot be matched to its subscription: the subscribe that is waiting
for it never hears of it. A refusal straight after `subscribed` hit exactly
that (#3502). The Rust client also stops waiting for a subscription's event
stream after its connect timeout and fails the subscribe as
`SubscriptionLost`, which its resubscribe loops retry, so a broker that does
reset early cannot hang it.

A cache watch on a Raft member that loses its leader is ended rather than
left to go quiet, with `shard_moved` naming no owner and `resume_from` at the
first change the member did not offer, or `cache_watch_lagged` at that change
for a client without `FEATURE_SHARD_MOVED`. Changes are applied only once
committed, so nothing below `resume_from` is missing on another member. The
Rust `Client` asks its entry broker and then each other broker it knows until
one serves the shard, so a member cut off in the minority does not hold the
watch until the deadline.

> `services/felix-broker-service/src/serving/quic/handlers/subscribe/tests/handle_subscribe.rs`,
> `a_replay_that_loses_its_shard_part_way_ends_as_a_move`,
> `a_replay_refused_before_the_client_reads_still_delivers_its_end`;
> `crates/sdk/felix-client/src/cluster/tests/lost_hello.rs`,
> `a_subscribe_whose_event_stream_lost_its_hello_is_retried`.

Any other failure while that history is being written (the shard closing on
the broker, or a read of its log failing) resets the event stream. It is never
finished bare, so a clean end before live delivery only ever follows a
last frame that says why (`subscription_ended`, or the error of a revoked
credential).

The Rust `Client` does this on its own: a subscription from
`Client::subscribe` and a cache watch from `Client::watch_cache`
follow their shard, and sharded subscriptions and watches report
`ShardEvent::ShardMoved` and `ShardedCacheWatchItem::ShardMoved` and resume the
shard. A cache watch resumes at `max(offset after the last change it
delivered, resume_from)`. `Connection` surfaces the frame as
`Subscription::shard_moved` and `CacheWatchItem::ShardMoved` and leaves the
resume to the caller.

Deleting a stream ends its subscriptions with `stream_deleted` instead (see
[StreamDeleted](#streamdeleted-server---client)). `Connection` reports it as
`Subscription::stream_deleted`, `ClusterSubscription::stream_deleted` returns
the same, and a sharded subscription reports `ShardEvent::StreamDeleted` for
each shard and does not try to resubscribe it.

## Topology

`topology` asks a broker which brokers a client may connect to. It is sent on an
authenticated control stream, and only to a broker that advertised
`FEATURE_TOPOLOGY`.

```json
{"type":"topology"}
```

```json
{"type":"topology_view","brokers":[
  {"node_id":"broker-a","addr":"10.0.0.4:5000"},
  {"node_id":"broker-b","addr":"10.0.0.5:5000"}
]}
```

`addr` is the broker's **client-facing** listener, which is a different listener
from the one brokers forward to each other on. A broker is listed only when the
cluster considers it able to serve and it has advertised where clients reach it;
one that has not is omitted rather than reported at an address that would refuse
the connection.

An empty list is a valid answer, not an error: it means the cluster has named no
client-reachable broker. A client MUST treat the answer as additive and keep the
endpoints it was configured with, so that a wrong or stale answer can never leave
it with fewer ways in than it started with.

The response carries no placement, capacity, or liveness detail. Those are the
cluster's business, and a tenant's client has no standing to read them.

## Shared Binary EventBatch
When `flags & 0x0004 != 0`, the event-stream frame payload is:

```
u32 count
repeated count times:
  u32 payload_len
  u8[payload_len] payload
```

The subscription is identified by the preceding `EventStreamHello`, so event
batches carry no per-subscriber identifier and the broker can share one encoded
frame across subscribers. The legacy `0x0002` format remains decodable.

## Event batch offsets

When `flags & 0x0020 != 0`, a `u64 base_offset` precedes the `u32 count`, after
the `u64 subscription_id` on the `0x0002` form, and at the very start of the
payload on the shared `0x0004` form:

```
u64 base_offset          # offset of the first payload
u32 count
repeated count times:
  u32 payload_len
  u8[payload_len] payload
```

A batch's offsets are contiguous, so one `u64` per *batch* is enough: payload
`i` sits at `base_offset + i`. That is what keeps offsets off the per-event cost
model: 8 bytes per batch, not per event.

Offsets belong to the **stream**, not to the subscriber, so the shared
encode-once frame still serves every subscriber that negotiated the bit. A
subscriber that did not negotiate it receives the frame without the field, so
the broker encodes at most one extra variant per batch regardless of how many
subscribers there are.

Two uses:

- **Checkpointing.** A client records the offset it last handled and resumes at
  that offset plus one after a reconnect.
- **Detecting loss.** Subscriber queues drop under `DropNew`, so consecutive
  delivered batches can have a gap, which the offsets make visible. A
  durable-stream subscription ends with `subscription_lagged` at its first dropped batch, so
  the gap is normally the last thing a client sees on it. Not every offset
  holds an event, though (below), so the number of events dropped between an
  event at `previous` and the next at `offset` is
  `offset - previous - 1 - skipped_before`. Before the first event there is no
  `previous`; count from the subscription's `start_offset` instead, as
  `offset - start_offset - skipped_before`. Writing it as `start_offset - 1`
  underflows an unsigned offset when `start_offset` is 0.

### Offsets that hold no event

A durable stream's log also holds records that are not events. Once the fleet
has finalized `generation_start`, a leader appends a **generation-start**
record whenever it starts serving a shard at a new generation, so its quorum
mark can cover the records it inherited: after a promotion, at either end of a
move, and when a cancelled move hands the shard back. A replicated leader that
opens a shard again at a generation it already led, as after a restart,
appends another. Each step of a move is a new generation, so a move can leave
several in a row. Below a Raft shard's offset-rule marker a record takes the next
offset like any other and is never delivered, not to a subscription, a
consumer group, or a Kafka fetch. A subscriber therefore sees `N-1` and then
`N+1` across a generation start at `N`. A trim record, the membership and
counter records storage format v9 defines, and the consumer group writes a
Raft shard keeps in its log, are skipped the same way and
counted in `skipped_before` like a generation start (`docs/storage-format.md`,
"Record kinds").

On a Raft shard of a fleet that has finalized `raft_snapshot_offsets`, the
shard's leader appends one offset-rule marker. From it on a shard's offsets
count records only: the marker, a new leader's blank entry, a membership
change, a trim and a group write take no offset, so they leave no gap and add
nothing to `skipped_before`
(`docs/per-shard-raft.md`, "The offset rule"). Offsets below the marker keep
the numbers they were given.

When `flags & 0x0800 != 0` (only ever alongside `0x0020`), a `u64 skipped_before`
and a `u8 skip_reason` follow `base_offset`:

```
u64 base_offset          # offset of the first payload
u64 skipped_before       # offsets just below base_offset that hold no event
u8  skip_reason          # why, see Skip reasons
u32 count
...
```

The broker sets it only on the batch whose first event follows such offsets, so
every other batch is byte-identical to the `0x0020` form. Like the offsets it is
a property of the stream, so it rides the shared frame as one more rare
variant. A client opts in by offering `0x0800` in `client_flags`; the broker
sends the bit only to a client that offered it. A frame with `0x0800` and not
`0x0020` is rejected.

It counts only the offsets *immediately* before the batch. If the batch carrying
it is itself dropped, the next gap includes those offsets and overstates the
drop by them. A drop is still reported, only its size is off.

A client that did not offer `0x0800` gets the frames it always got, and reads
the gap at generation starts as a drop. That is a false drop signal, once per
leader change, move or leader restart, and only after `generation_start` is
finalized.

### Skip reasons

`skip_reason` is part of the 0.8 layout of `0x0800`, not a negotiated bit of
its own. Every 0.8 client offers `0x0800` (it is in the 0.8 baseline), so
every 0.8 peer reads the byte, and a peer before 0.8 never gets this far: a
0.8 broker refuses it at the baseline check.

| Code | Name | What the skipped offsets were |
| --- | --- | --- |
| `0` | `removed` | Records retention or a trim removed before the reader got there, or records the broker never delivers: a generation start, and a shard's own entries below the offset-rule marker |
| `1` | `lost_in_reform` | Offsets in `[base next offset, offset_floor)` of a re-form: the control plane saw them committed and the copy the group re-formed from did not hold them, so acknowledged records there were lost (`docs/per-shard-raft.md`, "Re-forming a group") |
| `2` | `skipped_by_reform` | The rest of a re-form's jump, which it started past to stay clear of every offset an earlier epoch may have handed out. Nobody saw them committed, but a record a copy counted before a power cut may have been there, so a reader must not take them as empty |
| `255` | `unknown` | Not sent by a broker today. A reader reports any code it does not know under this name |

A reader MUST accept a code it does not know and report it as `unknown`,
never as `removed`, which would hide a loss. Refusing the frame would end
every subscription when a later release adds a reason. A new code needs no
new flag bit, because the byte is always there and the layout does not
change. Group records and cache watch changes carry the same reason by name, as
`skipped_reason` (see [GroupRecords](#grouprecords-server---client) and
[CacheEvent](#cacheevent-server---client)).

When one count covers runs with two reasons, such as records retention
removed just below a re-form's gap, the batch carries the more serious one:
`lost_in_reform`, then `skipped_by_reform`, then `removed`.

A broker reads where each re-form's lost range ends from the epoch's record
in its copy (`raft-epoch`, the base's `lost_end`). A run inside
`[base next offset, lost_end)` is `lost_in_reform` and the rest of the jump
is `skipped_by_reform`. A re-form planned before the control plane kept a
committed next offset records no end, and its whole jump reads as
`skipped_by_reform`, so a reader should still treat both re-form reasons as
a possible loss.

## Event batch publisher

When `flags & 0x2000 != 0`, the batch names the principal that published its
events: the `sub` of the token the broker accepted the write from. It follows
the offset fields, or the subscription id when there are none, and precedes
the count:

```
u64 base_offset          # with 0x0020
u64 skipped_before       # with 0x0800
u8  skip_reason          # with 0x0800
u8  publisher_len
u8[publisher_len] publisher
u32 count
...
```

One per batch: a publish batch comes from one connection, and a broker starts
a new frame where the publisher changes, as it does where offsets break. The
bit is independent of `0x0020`, so an in-memory stream's batch can carry a
publisher and no offset. A client opts in by offering `0x2000` in
`client_flags`; the broker sends the bit only to a client that offered it, and
only on a batch that has a publisher, so every other batch is byte-identical to
the frame without it. The JSON `event` and `event_batch` messages never carry
one. Consumer groups report the same value as `publisher` on a `GroupRecord`,
under `FEATURE_GROUP_PUBLISHER`.

What it proves: that this broker, or the broker that owns the shard, accepted
the write from a connection authenticated as that principal, and checked that
principal's permission to publish to the stream. It does not say who produced
the payload's contents, which a principal allowed to publish can set to
anything, and it is only as trustworthy as the broker and the token issuer.
A publish forwarded between brokers records the principal the owner verified
from the forwarded credential, not one the forwarding broker supplies.

Where the publisher comes from:

- **In-memory streams** report the principal of the publishing connection.
  Nothing is stored, so a replay from the ring reports what live delivery did.
- **Durable streams** report only what was stored with the record, so live
  delivery, a replay from any offset, a follower promoted to leader and a
  consumer group all see the same value. The record stores the principal id,
  at most 255 bytes, never the token. A subject longer than that is not
  recorded. It is off until enabled (see
  [`storage-format.md`](storage-format.md)): in a cluster by finalizing the
  `publisher_principal` fleet feature, and on a broker outside a cluster with
  `FELIX_RECORD_PUBLISHERS=true`. Records written before then have no
  publisher, and neither do records from a connection with no principal.

## Event batch timestamps

When `flags & 0x4000 != 0`, every event in the batch is preceded by the time
its record was appended, a `u64` of microseconds since the Unix epoch, before
the event's length:

```
...                      # subscription id, offset, skip and publisher fields
u32 count
repeat count times:
  u64 timestamp_micros   # with 0x4000
  u32 len
  u8[len] payload
```

One per event rather than one per batch, because a batch read from history can
hold records of several publishes. The broker stamps one time per publish
batch, at append, so every record of a publish has the same time and live
delivery reports exactly what a replay reads back. The bit is independent of
`0x0020`.

A client opts in by offering `0x4000` in `client_flags`. The broker sets it
only for a client that offered it, and only on a batch whose records have
stored times: in-memory streams store none, so their batches never carry it.
Every other batch is byte-identical to the frame without the bit. The JSON
`event` and `event_batch` messages never carry a time. Consumer groups report
the same value as `timestamp_micros` on a `GroupRecord`, under
`FEATURE_RECORD_TIMESTAMPS`, and `offset_for_time` searches the same values.

The time is the clock of the broker that led the shard when the record was
written, not the publisher's. A follower stores that time with each record it
replicates, so a new leader reports the same times for the records it
inherited as the old leader did. Brokers carry it under the `RECORD_TIMES`
peer capability (`docs/internal-protocol.md`); a record replicated to or from
a broker that predates it is stamped with the follower's own clock, normally
later than the leader's by the replication delay.

## Extended frames and record headers

The extension word carries two layout changes: record headers, below, and a
[named shard](#naming-a-shard-in-a-binary-batch) on a publish batch. A third bit
marks a [binary operation](#binary-operations), which is not a batch.

A record can carry a key and headers: named byte values, such as a trace id or a
content type, that travel with the record but are not part of its payload. The
key is the record's own and does not route; a batch's shard still comes from its
batch routing key (`0x0040`, `BINARY_PUBLISH_KEYED`). They ride in a new frame layout, selected by `EXTENDED` (`0x8000`) in
the frame flags. A single broker serves it, and a clustered broker does once
its fleet has finalized `record_headers`; this page defines the bytes so that
clients and brokers can be built against them.

`0x8000` was the last free flag bit, so it does not select one layout. It says
the payload starts with a big-endian `u32` extension word, ahead of every other
prefix (the acked prefix, the routing key and the subscription id). Each bit of
that word selects a layout change, the way a flag does:

| Bit | Name | Meaning |
| --- | --- | --- |
| `0x0000_0001` | `EXT_RECORD_HEADERS` | Each record is preceded by a record headers block |
| `0x0000_0002` | `EXT_PUBLISH_SHARD` | A binary publish batch names its shard. See [Naming a shard in a binary batch](#naming-a-shard-in-a-binary-batch) |
| `0x0000_0004` | `EXT_BINARY_OP` | The frame is a cache, counter or group operation. Not served yet. See [Binary operations](#binary-operations) |

`EXTENDED` is valid only on a binary publish batch (`0x0001`, with or without
`0x0008`), a per-subscriber event batch (`0x0002`) and a shared event batch
(`0x0004`), and with no other flag when the word is exactly `EXT_BINARY_OP`. A
receiver MUST reject it on any other frame, including a JSON message and a
publish ack. It MUST also reject an extension word of zero and one with a bit
that frame does not have, such as `EXT_BINARY_OP` on a batch, for the same reason
as an unknown flag bit: the word changes how the rest of the payload is read.

### Negotiating it

Offers travel in `auth` and `auth_ok` like the extended feature word does. The
frame flag says a second word exists, and the word says which extension bits:

```json
{"type":"auth","tenant_id":"t1","token":"...","client_flags":32793,"client_flags_ext":3}
{"type":"auth_ok","server_flags":32793,"server_flags_ext":3}
```

JSON has no hex, so for reading: `32793` is `0x8019`, which is `EXTENDED` (`0x8000`)
with `BINARY_PUBLISH_BATCH` (`0x0001`), `BINARY_PUBLISH_ACKED` (`0x0008`) and
`BINARY_PUBLISH_ACK` (`0x0010`). `client_flags_ext` and `server_flags_ext` of `3`
are `EXT_RECORD_HEADERS` (`1`) and `EXT_PUBLISH_SHARD` (`2`).

- A client sets `0x8000` in `client_flags` and sends `client_flags_ext` only when
  it offers an extension bit. A client that offers none sends the `auth` it
  always did.
- A broker sets `0x8000` in `server_flags` and sends `server_flags_ext` only to a
  client that offered `0x8000`, and only when it serves an extension bit.
- A reader counts the extension word only when the flags carry `0x8000`. Absent
  means none.
- A peer sets `0x8000` on a frame only when the other side offered the matching
  extension bit.

A broker refuses a frame that carries `0x8000` with an `unsupported frame flags`
error unless the connection negotiated it, and likewise a frame whose extension
word has a bit the connection did not negotiate, so a client that skips the offer would
only learn that from a failed publish. On the control stream the refusal is an
`error` message and the stream goes on; on a publish-only uni stream, which has
no way to answer, it ends the stream.

A broker answers `EXT_RECORD_HEADERS` only when it accepts record
headers when the client authenticates. A broker in a cluster does so once its
fleet has finalized `record_headers`, and until then the answer carries neither
`0x8000` nor the word. A uni stream gets no
`auth_ok`, so a client that offers on one relies on what its control stream was
told.

`0x8000` is not part of `KNOWN_FLAGS`, which is what a peer that has no extension
advertises, and not part of `ORIGINAL_V1_FLAGS`. The Rust helpers are
`offer_flags`, `answer_flags` and `peer_flags_ext` in `felix-wire`, with
`FLAG_EXTENDED`, `EXT_RECORD_HEADERS`, `EXT_PUBLISH_SHARD` and `KNOWN_EXT_FLAGS`
as the constants.

### Naming a shard in a binary batch

`EXT_PUBLISH_SHARD` (`0x0000_0002`) is valid only on a binary publish batch. It
puts a big-endian `u32 shard` in the payload after the acked prefix (`u64
request_id`, `u8 ack_mode`) and the idempotent producer prefix (`u64
producer_id`, `u64 sequence`), when the frame has them, and before the routing
key prefix (`u16 key_len` and the key):

```
u32 extension_word          # 0x0000_0002
u64 request_id, u8 ack_mode # when 0x0008 is set
u64 producer_id, u64 sequence # when 0x0100 is set
u32 shard
u16 key_len, u8[key_len] key  # when 0x0040 is set
... then the Binary PublishBatch body
```

The batch goes to that shard instead of the one its key hashes to. A key can
still travel with it and routes nothing. A shard the stream does not have is
refused `invalid_request` when the batch is acknowledged and dropped when it is
not. An event batch never carries it, and a broker refuses one that does.

A client offers it in `client_flags_ext` (with `0x8000` in `client_flags`). A
broker always serves it and answers it in `server_flags_ext`. See
[Named shards](#named-shards) for what the shard means.

### The record headers block

Every number is big-endian.

| Field | Size | Meaning |
| --- | --- | --- |
| `flags` | 1 | Bit 0: a key follows. Every other bit MUST be 0 |
| `key_len`, `key` | 4 + `key_len` | Present only when bit 0 is set. An empty key is a key |
| `count` | 4 | Number of headers |
| per header: `name_len` | 2 | |
| per header: `name` | `name_len` | UTF-8, not empty |
| per header: `value_len` | 4 | |
| per header: `value` | `value_len` | Any bytes, possibly none |

Names may repeat and keep the order they were sent in. A receiver rejects a block
that is truncated, has bytes after its last header, sets a reserved flag bit,
has an empty or non-UTF-8 name, or declares a `count` that the remaining bytes
cannot hold.

A record with no key and no headers has no block. Senders send nothing for it
(a block length of zero in a frame), and a receiver rejects the five bytes an
empty block would take, so "none" has one encoding. The `felix-wire` type is `RecordHeaders`, with `encode`, `decode`
and `validate`. `validate` checks a raw block without allocating, for a layer
that only stores or forwards it and can keep the block as opaque bytes.

### Where the block goes

With `EXT_RECORD_HEADERS`, every record in a batch gets a `u32 block_len` and the
block before its payload. A `block_len` of zero means that record has none.

```
u32 extension_word          # 0x0000_0001
...                         # the batch's other prefixes, unchanged
u32 count
repeat count times:
  u64 timestamp_micros      # event batches with 0x4000 only
  u32 block_len             # 0 = no block
  u8[block_len] block
  u32 payload_len
  u8[payload_len] payload
```

Everything that reads at a fixed offset moves four bytes: the acked prefix's
`request_id` is at offset 4, and an event batch's `base_offset` follows the
extension word and the subscription id. The batch's routing key prefix (`0x0040`)
is unchanged and still follows the acked and producer prefixes.

An encoder sets `0x8000` only when at least one record has a block. A batch
whose records have none is byte-identical to the frame without the extension, so
a peer that never negotiated it cannot tell the difference. A decoder checks every
non-empty block and rejects the frame if one is invalid.

### What the broker does with headers

A durable stream stores each record's block with the record, so live delivery,
replay from the ring, replay from disk and a restart all report the same blocks.
An in-memory stream delivers them without storing anything. A subscriber that
negotiated `EXT_RECORD_HEADERS` gets them on its event frames, one block (or a
zero length) per record; every other subscriber gets exactly the frame it got
before. Consumer groups do not deliver headers.

In a cluster, a shard's Raft entries carry the blocks, so every member's log
holds exactly the records the leader's does and a new leader delivers the same
headers. The ingress broker forwards them only to an owner that offers the
`RECORD_HEADERS` peer capability
([the peer protocol](internal-protocol.md#authorization-across-a-forward)).

Header names that start with `felix.` are reserved for Felix's own listeners
(the MQTT listener will use `felix.mqtt.*`). A publish that carries one is
refused. An acknowledged publish gets an `invalid_request` error and nothing is
written; a fire-and-forget publish has no way to be told, so the batch is dropped
and counted in `felix_publish_requests_total{result="error"}`.

A single broker always offers `EXT_RECORD_HEADERS`, so a subscriber can read
the blocks a log already holds even after `FELIX_RECORD_HEADERS` is turned off.
That switch only decides whether a publish that carries headers is accepted.

A client normally learns whether headers are available from negotiation: a
cluster member whose fleet has not finalized `record_headers` does not accept
them, so it answers `AuthOk` without `server_flags_ext`, and the Rust client
then returns
`RecordHeadersError::Unsupported` before it sends anything. A frame with
`FLAG_EXTENDED` sent anyway is refused as `unsupported frame flags`, and nothing
is stored.

`feature_not_enabled` with `detail.reason` = `record_headers` is what a publish
gets that carries headers after negotiation but cannot be stored with them:
the single broker's `FELIX_RECORD_HEADERS` switch is off, or the publish is
forwarded to a shard owner that predates headers or has not yet seen the
finalize (a moment after the finalize, while brokers learn of it one by one).
A fire-and-forget publish has no
way to be told, so the batch is dropped and counted in
`felix_publish_requests_total{result="headers_refused"}`. The broker never
stores a record without headers it was sent.

A durable stream shard on Raft stores the blocks in its own log entries, so
every member holds them. It takes headers once the fleet has finalized
`raft_record_headers` as well as `record_headers`; until then such a publish
gets `feature_not_enabled` with `detail.reason` = `record_headers`, and the
message names `raft_record_headers`. Nothing is written.

A retried idempotent batch is matched on its payloads, as before; its headers
are not part of that check, so a re-send with different headers is matched to
the batch already stored and the new headers are not kept.

## Binary operations

> **Not served yet.** `felix-wire` can encode and decode these frames, but no
> broker answers `EXT_BINARY_OP` and no client offers it. A broker refuses such a
> frame as it refuses any frame flag that was not negotiated.

Cache, counter and consumer group requests have a binary form that does the same
as the JSON form in fewer bytes: a value is not base64, and no field name is
sent. A frame carries one request, one answer, or the changes of a cache watch.

A binary operation has the flags `0x8000` (`EXTENDED`) and nothing else, and the
extension word `0x0000_0004` (`EXT_BINARY_OP`) and nothing else. Integers are
big-endian:

```text
u32 magic, u16 version, u16 flags = 0x8000, u32 length     the 12-byte header
u32 extension word = 0x00000004
u8  op
u8  op_flags
u64 request_id
...  body, to the end of the frame
```

An answer repeats the request's `request_id`.

Below, `str16` is a `u16` length and that many bytes of UTF-8. Keys are UTF-8
too. A field in brackets is there only when its flag is set in `op_flags`, and
fields come in the order listed. Every request body starts with its names:

```text
cache:  str16 tenant, str16 namespace, str16 cache
group:  str16 tenant, str16 namespace, str16 stream, u32 shard, str16 group
```

With flag `0x80` the expected identity follows the names, as a `u8` length and 1
to 64 bytes. It is the identity a broker gave the client with an earlier answer,
and names the cache or group that answer came from. If the cache or group was
deleted and created again since, the broker applies nothing and answers
[`stale_identity`](#error-codes). A client sends it back as it came and reads
nothing into it.

### Binary requests

| Op | Request | Names | Flags | Body after the names and identity |
| --- | --- | --- | --- | --- |
| `0x10` | `cache_put`, `cache_put_if` | cache | `0x01` ttl, `0x02` if absent, `0x04` if version, `0x08` lease token, `0x80` identity | [`u64` ttl_ms], [`u64` version], `u32` key length, key, then the value to the end |
| `0x11` | `cache_get` | cache | none | the key, to the end |
| `0x12` | `cache_delete`, `cache_delete_if` | cache | `0x04` if version, `0x80` identity | [`u64` version], then the key to the end |
| `0x13` | `counter_add` | cache | none | `i64` delta, then the key to the end |
| `0x14` | `counter_get` | cache | none | the key, to the end |
| `0x20` | `group_poll` | group | `0x01` consumer, `0x02` reclaim, `0x04` visibility | `u32` max_records, `u64` wait_ms, [`u8` length, consumer], [`u64` visibility_ms] |
| `0x21` | `group_ack` | group | `0x80` identity | `u64` offset |
| `0x22` | `group_nack` | group | `0x01` delay, `0x02` attempts, `0x80` identity | `u64` offset, [`u64` delay_ms], [`u32` attempts] |
| `0x23` | `group_extend` | group | `0x80` identity | `u64` offset, `u32` attempts, `u64` extend_ms |
| `0x24` | `group_dead_letter` | group | `0x80` identity | `u64` offset |

A cache put or delete may carry an identity only with "if version". "If absent"
and "if version" exclude each other, and "lease token" needs one of them.

### Binary answers

| Op | Answer | Flags | Body |
| --- | --- | --- | --- |
| `0x80` | ok | none | empty |
| `0x82` | cache value | `0x01` found, `0x02` version, `0x04` identity | [`u64` version], [`u8` length, identity], then the value to the end when found |
| `0x83` | condition result | `0x01` applied, `0x02` version, `0x04` lease, `0x08` lease refused, `0x10` identity | [`u64` version], [`u8` length, identity], [`u64` expires_at, `str16` token], [`str16` reason] |
| `0x84` | counter value | `0x01` present | [`i64` value] |
| `0x85` | group records | `0x01` identity, `0x02` term | [`u8` length, identity], [`u64` term], `u32` count, records |
| `0x86` | group extended | none | `u64` visible_ms |
| `0x8E` | not leader | none | `str16` node_id, `str16` addr (empty when not known), `u64` generation |
| `0x8F` | error | none | `u16` code, `u8` retry class, `str16` message, `str16` reason, `u64` retry_after_ms, `u64` limit_bytes |
| `0x90` | cache changes | none | `u32` count, changes. The request id is the subscription id |

A missing key has "found" clear. A present key with an empty value has it set
and no bytes after it. In a condition result, "lease" and "lease refused"
exclude each other.

The code and retry class of an error are the numbers in [Error codes](#error-codes).
An empty reason, and zero in `retry_after_ms` or `limit_bytes`, mean the field is
absent.

One record of a group records answer:

```text
u8  flags            0x01 skipped, 0x02 publisher, 0x04 timestamp
u64 offset
u32 attempts
[u64 skipped_before, u8 skip_reason]
[str16 publisher]
[u64 timestamp_micros]
u32 payload length, payload
```

One change of a cache changes frame:

```text
u8  flags            0x01 value (clear is a delete), 0x02 expires, 0x04 skipped
u64 offset
[u64 expires_at_millis]
[u64 skipped_before, u8 skip_reason]
u32 key length, key
[u32 value length, value]
```

The [skip reasons](#skip-reasons) are those of an event batch.

### What a decoder refuses

These come from a stranger, so a receiver MUST refuse:

- a frame with another flag beside `0x8000`, or another bit in the word
- an op it does not know, and an answer where a request belongs
- a bit in `op_flags`, or in a record's or change's flags, that is not listed
  above, and flags that exclude each other
- a length or count larger than the bytes left can hold, checked before anything
  is allocated for it. A record takes at least 17 bytes and a change 13
- bytes left after a body whose end is fixed
- text that is not UTF-8, an identity of 0 or over 64 bytes, and a skipped count
  of 0

An error code, retry class or skip reason it does not know is not refused. They
do not change the layout, and are read as in the other frames.

### Binary operation examples

A put of `hi` under `board-42/cursor/7` in cache `boards`, namespace `canvas`,
tenant `acme`, with request id 1042, is 71 bytes:

```text
464c5831 0001 8000 0000003b          header: flags 0x8000, length 59
00000004                             extension word: EXT_BINARY_OP
10 00 0000000000000412               cache put, no flags, request 1042
0004 61636d65                        "acme"
0006 63616e766173                    "canvas"
0006 626f61726473                    "boards"
00000011                             key length 17
626f6172642d34322f637572736f722f37   "board-42/cursor/7"
6869                                 "hi"
```

A poll of group `workers` on shard 0 of stream `jobs`, namespace `default`, for
up to 32 records with a one-second wait, is 72 bytes:

```text
464c5831 0001 8000 0000003c          header: flags 0x8000, length 60
00000004                             extension word: EXT_BINARY_OP
20 00 0000000000000412               group poll, no flags, request 1042
0004 61636d65                        "acme"
0007 64656661756c74                  "default"
0004 6a6f6273                        "jobs"
00000000                             shard 0
0007 776f726b657273                  "workers"
00000020 00000000000003e8            max_records 32, wait_ms 1000
```

These two and one of every other request and answer are in the
[test vectors](#test-vectors), in `binary_operations.json`.

## ALPN

Client listeners use the ALPN id `felix/1` (`felix_wire::CLIENT_ALPN`). A
client offering it gets it; a client offering only other ids (for example a
broker's `felix-internal/1`) fails the handshake. A client offering no ALPN is
still accepted, because QUIC's strict ALPN rule would otherwise lock out every
client built before the id existed: the broker reads the ALPN extension from
the ClientHello and starts the handshake on a config with or without ALPN to
match. `FELIX_TLS_REQUIRE_ALPN=true` removes that compatibility path. A client
should offer `felix/1` only to brokers that have it; an older broker lists no
ALPN and refuses any client that offers one.

For that reason the shipped clients offer `felix/1` only when asked:
`felix_client::quic_client_config(roots, true)` in Rust, `offer_alpn=True` in
Python, and `offerAlpn` in TypeScript. Turn it on in every client before
setting `FELIX_TLS_REQUIRE_ALPN` on the brokers.

## Unknown requests and the extension area

A broker that advertises `FEATURE_UNSUPPORTED` (0x2000) answers a request whose
`type` it does not know with
`{"type":"unsupported","request_type":...,"request_id":...}` and keeps serving
the stream, provided the client offered the same bit. A client that did not
gets the old behaviour: the stream is closed. `{"type":"extension","name":...,
"request_id":...,"body":...}` is a reserved area for requests named by string
rather than by a new variant; today's broker implements none and answers every
one with `unsupported` (with `extension` set to the name). Decoders map an
unknown `type` to `Message::Unknown` rather than failing, so a new request no
longer needs its own feature bit before a client can try it.

`stream_shards_view` may carry `routing` (`modulo` or `jump_hash`); absent means
`modulo`. The broker sends it for a stream created with `jump_hash` routing and
omits it otherwise.

## Future Compatibility
- Undefined `flags` bits are reserved. Receivers MUST reject frames carrying an
  unrecognised bit instead of ignoring it: flag bits select the payload layout, so
  masking an unknown bit off means confidently misparsing the body rather than
  failing. `0x0008` is the cautionary case; see Binary acked PublishBatch.
- All sixteen flag bits are now defined. A further layout change is a bit of the
  extension word, negotiated in `client_flags_ext` and `server_flags_ext`.
- Future message types must be version-gated.

## Test Vectors
Client implementations MUST validate against shared vectors in:
`crates/protocol/felix-wire/tests/vectors/`

The extended layout has two. `binary_publish_headers`: a publish batch for tenant
`t`, namespace `n`, stream `s` with two records. The first has a block holding
one header, `a: 1`; the second has none. The frame is:

```
464c5831 0001 8001 00000032      header: flags 0x8001 (EXTENDED | BINARY_PUBLISH_BATCH)
00000001                         extension word: EXT_RECORD_HEADERS
0001 74  0001 6e  0001 73        tenant, namespace, stream
00000002                         count
0000000d                         record 0: block length 13
00 00000001 0001 61 00000001 31  block: no key, one header a: 1
00000002 7031                    record 0: payload "p1"
00000000                         record 1: no block
00000002 7032                    record 1: payload "p2"
```

`binary_publish_shard` is the same stream with one record, `p1`, named to shard 3:

```
464c5831 0001 8001 0000001b      header: flags 0x8001 (EXTENDED | BINARY_PUBLISH_BATCH)
00000002                         extension word: EXT_PUBLISH_SHARD
00000003                         shard 3
0001 74  0001 6e  0001 73        tenant, namespace, stream
00000001 00000002 7031           count 1, payload "p1"
```

## Conformance
All clients SHOULD pass the shared conformance suite (felix-conformance).
