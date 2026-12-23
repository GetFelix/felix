# Binary cache, counter and group frames: design

Status: proposed, nothing is built. Tracks
[#3364](https://github.com/GetFelix/felix/issues/3364) and targets 0.9. It is
not part of the 0.8 baseline. Code references are to main at `78ae62b0f`.

Publishes and events travel as binary frames. Cache, counter and consumer group
requests are still JSON: values are base64, which adds a third. This design
gives those requests a binary layout.

The issue asks for binary frames behind a negotiated bit, and a small number (a
handle) that stands for a cache or group once the client has opened it. This
page specifies the binary frames with names in every request. It recommends
leaving handles for [later](#handles-later), which is [to decide](#to-decide).

## In short

- One new extension bit, `EXT_BINARY_OP` (`0x0000_0004`), selects the layout.
  No frame flag is free.
- Every request carries its names. The broker keeps nothing between requests.
- A settle (ack, nack, extend, dead letter) and a versioned cache write may name
  the identity of the group or cache it expects. A broker that serves another
  one does nothing and says so. A client that cannot send the identity does not
  send the request.
- Frames between brokers do not change.
- Rare group administration, opening a watch and every other request stay JSON.
- The Rust client has to keep its group streams open for the group half to pay.
  Today each group request opens and authenticates a stream of its own.

## What the code does today

A frame is a 12-byte header and a payload. With no flags set the payload is a
JSON message (`client/message.rs:1369` `encode`). The messages this page is
about start at `client/message.rs:661` `CachePut`,
`client/message.rs:890` `CounterAdd` and `client/message.rs:984` `GroupPoll`.
Their values go through a base64 serializer.

The broker reads one control stream frame at a time and finishes each request
before it reads the next, a waiting group poll included. A frame with flags it
did not negotiate is answered with an error and the stream goes on
(`streams/control.rs:218` `refuses_frame`). JSON that does not decode ends the
stream (`streams/control.rs:299` `decode`).

A cache request is authorized by key (`control/authz.rs:167` `authorize_cache`),
checked against the registry (`control/cache.rs:71` `cache_exists`), and routed
by the key's hash to the broker that owns the shard
(`serving/cache_routing.rs:36` `resolve_cache_route`), which may be this one or
another. A refused permission closes the stream (`control/cache.rs:61` `Close`),
and the `error` it sends carries no request id.

A group request is authorized by group name
(`control/authz.rs:124` `authorize_group`). Only the shard's leader serves it.
Any other broker answers `not_leader` (`control/group.rs:880` `group_admit`),
and nothing is forwarded (`serving/group_ops.rs:9` `forwarding`).

The Rust client sends cache and counter requests over a pool of long-lived
streams, one request at a time on each (`cache/worker.rs:4` `sequential`). Each
group request gets a new stream, with its own `auth`
(`client/groups.rs:718` `open_event_stream`).

## Negotiation

All sixteen frame flags are taken. The last, `FLAG_EXTENDED`
(`client/flags.rs:174` `FLAG_EXTENDED`), says that the payload starts with a
`u32` extension word, and two bits of that word are in use:
`client/flags.rs:184` `EXT_RECORD_HEADERS` (`0x1`) and
`client/flags.rs:193` `EXT_PUBLISH_SHARD` (`0x2`). `docs/protocol.md` says a
further layout change is a bit of the extension word.

The new bit is `EXT_BINARY_OP = 0x0000_0004`, offered in
`client_flags_ext` and answered in `server_flags_ext`. It is a layout bit, so it
belongs with the flags and needs no feature bit of its own.
`ORIGINAL_V1_FLAGS` and the 0.8 baseline lists stay as they are. Whether a
broker serves counters, groups, lease tokens or watches is still said by the
feature bits that say it today, and a client checks them before it sends the
binary form, as it does for the JSON form.

A binary operation frame has the flags `0x8000` and nothing else, and the
extension word `0x0000_0004` and nothing else. Two rules in the code have to
change with it:

- `FLAG_EXTENDED` is documented and enforced as valid only with a publish or
  event batch flag (`quic/codec.rs:23` `refuses_frame`). It becomes valid alone
  when the word is exactly `EXT_BINARY_OP`.
- `client/binary.rs:87` `take_extension` accepts any bit in `KNOWN_EXT_FLAGS`.
  Adding the new bit there would let a publish batch carry it and be parsed as
  if it were absent. Each decoder must name the bits it accepts: the batch
  decoders keep the two they know, and the operation decoder takes only `0x4`.

A frame that breaks either rule is refused the way an unknown flag is.

Negotiation is per control stream, like every other bit. A client that talks to
several brokers during an upgrade may use the binary form on one stream and JSON
on the next.

The bit is for control streams. A publish-only uni stream has no way to answer a
request, and it shares the frame check with the control stream
(`streams/uni.rs:78` `refuses_frame`). The broker leaves the bit out of what a
uni stream negotiates, so an operation frame there ends the stream, as any other
unsupported flag does.

### Every pairing

A 0.7 peer is refused at `auth`, so only 0.8 and 0.9 can meet.

| Client | Broker | What is exchanged |
| --- | --- | --- |
| 0.8 | 0.8 | Today's frames |
| 0.8 | 0.9 | Today's frames. The client does not offer the bit, so `auth_ok` does not name it and the broker never sends the layout |
| 0.9 | 0.8 | Today's frames after `auth`. With default settings a 0.8 Rust client sends `client_flags_ext: 3` (`felix-client/src/config.rs:183` `record_headers`) and a 0.9 client sends `7`. The broker answers with the bits both sides have (`quic/codec.rs:45` `negotiated_ext`), so its `auth_ok` is the one it always sent |
| 0.9, option off | 0.9 | Today's frames, `auth` included |
| 0.9 | 0.9 | Binary for the operations below, JSON for the rest |

A broker rolled back to 0.8 needs nothing special. Its connections drop, the
client authenticates again, and the bit is not in the answer, so the client goes
on in JSON. A JSON request cannot carry an expected identity, so on a JSON
stream the client [does not send](#when-the-identity-cannot-be-sent) a write or
settle that has one.

The third row's changed number is how any bit is offered. The 0.8 broker ignores
a bit it does not know in an offer. The conformance suite pins the frames of the
first four rows byte for byte.

The client has an option that turns the offer off, and the broker has none. The
option gives measurements a JSON arm on the same build and gives an application
a way back.

## Frame layout

Everything is big-endian. Every frame starts the same way:

```text
u32 magic, u16 version, u16 flags = 0x8000, u32 length     the 12-byte header
u32 extension word = 0x00000004
u8  op
u8  op_flags
u64 request_id
...  body, which runs to the end of the frame
```

That is 26 bytes before the body. An answer repeats the request's `request_id`.
An `op_flags` bit the operation does not define is refused, because it may
change the body. Bytes left over after a body of fixed shape are refused too.

Text is UTF-8. A `str16` is a `u16` length and that many bytes. Fields shown in
brackets are present only when the flag beside them is set, in the order listed.

Every request body starts with its names:

```text
cache:  str16 tenant, str16 namespace, str16 cache
group:  str16 tenant, str16 namespace, str16 stream, u32 shard, str16 group
```

A request with `op_flags` `0x80` then has `u8` length and that many bytes: the
[expected identity](#expected-identity). Only the ops marked below allow it.

### Requests

| Op | Request | Names | Identity | Flags | Body after names and identity |
| --- | --- | --- | --- | --- | --- |
| `0x10` | cache put | cache | with if version | `0x01` ttl, `0x02` if absent, `0x04` if version, `0x08` lease token | [`u64` ttl_ms], [`u64` version], `u32` key length, key, then the value to the end |
| `0x11` | cache get | cache | no | none | the key, to the end |
| `0x12` | cache delete | cache | with if version | `0x04` if version | [`u64` version], then the key to the end |
| `0x13` | counter add | cache | no | none | `i64` delta, then the key to the end |
| `0x14` | counter get | cache | no | none | the key, to the end |
| `0x20` | group poll | group | no | `0x01` consumer, `0x02` reclaim, `0x04` visibility | `u32` max_records, `u64` wait_ms, [`u8` length, consumer], [`u64` visibility_ms] |
| `0x21` | group ack | group | yes | none | `u64` offset |
| `0x22` | group nack | group | yes | `0x01` delay, `0x02` attempts | `u64` offset, [`u64` delay_ms], [`u32` attempts] |
| `0x23` | group extend | group | yes | none | `u64` offset, `u32` attempts, `u64` extend_ms |
| `0x24` | group dead letter | group | yes | none | `u64` offset |

"If absent" and "if version" together are refused, and so is "lease token"
without one of them.

Every binary request has a request id and gets an answer. The JSON cache
messages may leave the id out, which asks for a best-effort answer and closes
the stream. A caller that wants that keeps using JSON.

### Answers

| Op | Answer | Flags | Body |
| --- | --- | --- | --- |
| `0x80` | ok | none | empty |
| `0x82` | cache value | `0x01` found, `0x02` version, `0x04` identity | [`u64` version], [`u8` length, identity], then the value to the end |
| `0x83` | condition result | `0x01` applied, `0x02` version, `0x04` lease, `0x08` lease refused, `0x10` identity | [`u64` version], [`u8` length, identity], [`u64` expires_at, `str16` token], [`str16` reason] |
| `0x84` | counter value | `0x01` present | [`i64` value] |
| `0x85` | group records | `0x01` identity, `0x02` term | [`u8` length, identity], [`u64` term], `u32` count, records |
| `0x86` | group extended | none | `u64` visible_ms |
| `0x8E` | not leader | none | `str16` node_id, `str16` addr (empty when not known), `u64` generation |
| `0x8F` | error | none | `u16` code, `u8` retry, `str16` message, `str16` reason, `u64` retry_after_ms, `u64` limit_bytes |
| `0x90` | cache changes | none | `u32` count, changes |

One record in a group records answer:

```text
u8  flags            0x01 skipped, 0x02 publisher, 0x04 timestamp
u64 offset
u32 attempts
[u64 skipped_before, u8 skip_reason]
[str16 publisher]
[u64 timestamp_micros]
u32 payload length, payload
```

One change in a cache changes frame:

```text
u8  flags            0x01 value (absent means deleted), 0x02 expires, 0x04 skipped
u64 offset
[u64 expires_at_millis]
[u64 skipped_before, u8 skip_reason]
u32 key length, key
[u32 value length, value]
```

The error code and retry numbers are the ones the binary publish ack uses
(`client/error_code.rs:148` `to_u16`), and skip reasons are the ones an event
batch uses (`message/fields.rs:191` `code`). Zero in `retry_after_ms` or
`limit_bytes`, and an empty reason, mean the field is absent. `limit_bytes` is
new to a binary error; the publish ack does not carry it.

A cache changes frame travels on the watch's own event stream. Its
`request_id` is the subscription id. A watch gets them when the control
stream that opened it negotiated the bit. The broker puts the changes already
queued into one frame, up to its event batch byte limit, and never waits for
more. That covers replayed and snapshot values as well as live changes. Every
other frame on the stream stays JSON: `event_stream_hello`, and the last frames
`cache_watch_lagged`, `shard_moved` and `error`. They come at most once each,
and a reader tells them apart by the frame flags. The last frame is still
written after every change queued before it.

### Limits and errors

- A frame obeys the limits every client frame does: 16 MiB by default, and
  64 KiB before `auth`
  (`felix-broker-service/src/config/defaults.rs:11` `DEFAULT_MAX_FRAME_BYTES`,
  `:14` `DEFAULT_PREAUTH_MAX_FRAME_BYTES`). Before `auth` nothing has been
  negotiated, so an operation frame is answered `unsupported frame flags`.
- A name is at most 65,535 bytes, the reach of its length field. A client with a
  longer one uses JSON.
- A consumer name is 1 to 128 bytes, as now
  (`control/group.rs:20` `MAX_CONSUMER_NAME_BYTES`).
- An identity is 1 to 64 bytes.
- An error message is cut to 512 bytes on a character boundary, as a publish
  ack's is (`streams/writer.rs:47` `MAX_ACK_MESSAGE_BYTES`).
- The broker caps the poll wait and the visibility as it does today
  (`control/group.rs:136` `group_max_wait_ms`), and a poll still stops reading
  after 4 MiB of payload (`queue/group.rs:12` `MAX_POLL_BYTES`).
- A binary put is refused with `limit_exceeded` when the value would not fit a
  JSON `cache_value` under the broker's frame limit. Without base64 a client
  could store a value of about 16 MiB that no JSON client could read, since it
  needs about 21 MiB as JSON. The limit can go when JSON cache reads do.

There is one new error code, `stale_identity` (number 21, retry class `fatal`):
the cache or group the request expected is not the one here, and nothing was
applied.

`not leader` is sent to a client that offered `FEATURE_REDIRECT`. Any other gets
an `error` with code `not_leader`, as in JSON.

### Two frames, byte by byte

A put of `hi` under `board-42/cursor/7` in cache `boards`, namespace `canvas`,
tenant `acme`, with request id 1042, is 71 bytes:

```text
464c5831 0001 8000 0000003b      header: flags 0x8000, length 59
00000004                         extension word: EXT_BINARY_OP
10 00 0000000000000412           cache put, no flags, request 1042
0004 61636d65                    "acme"
0006 63616e766173                "canvas"
0006 626f61726473                "boards"
00000011                         key length 17
626f6172642d34322f637572736f722f37   "board-42/cursor/7"
6869                             "hi"
```

A poll of group `workers` on shard 0 of stream `jobs`, namespace `default`, for
up to 32 records with a one-second wait, is 72 bytes:

```text
464c5831 0001 8000 0000003c      header: flags 0x8000, length 60
00000004                         extension word: EXT_BINARY_OP
20 00 0000000000000412           group poll, no flags, request 1042
0004 61636d65                    "acme"
0007 64656661756c74              "default"
0004 6a6f6273                    "jobs"
00000000                         shard 0
0007 776f726b657273              "workers"
00000020 00000000000003e8        max_records 32, wait_ms 1000
```

### Sizes against today's JSON

Counted in whole frames, headers included, with the names above. The JSON side
follows the serializer's field order and compact form, checked against the
`cache_put`, `cache_get` and `cache_value` vectors in
`crates/protocol/felix-wire/tests/vectors/`. Request ids have four digits and
record offsets five.

| Frame | JSON | Binary | Saved |
| --- | --- | --- | --- |
| cache put, 100-byte value | 294 | 169 | 43% |
| cache put, 1,024-byte value | 1,526 | 1,093 | 28% |
| ok | 49 | 26 | 47% |
| cache get | 133 | 65 | 51% |
| cache value, 100 bytes, version and identity | 296 | 143 | 52% |
| counter add | 145 | 73 | 50% |
| counter value | 66 | 34 | 48% |
| group poll | 168 | 72 | 57% |
| group records, empty | 67 | 30 | 55% |
| group records, 1 of 100 bytes, term and identity | 254 | 181 | 29% |
| group records, 32 of 100 bytes, term and identity | 6,082 | 3,808 | 37% |
| group ack | 150 | 68 | 55% |
| group ack with an expected identity | 150 | 94 | 37% |
| cache change, 100-byte value | 244 | 164 | 33% |

A group request today also pays for its stream. For tenant `acme` the Rust
client's `auth` is 154 bytes plus the token, and `auth_ok` is about 130. Next to
that, the frame itself is the smaller part, which is why the client half matters.

### Where each current field goes

| JSON message | Field | New place |
| --- | --- | --- |
| every request | `tenant_id`, `namespace`, `cache` or `stream`, `shard`, `group` | the names at the start of the body |
| every request and answer | `request_id` | the operation header |
| `cache_put`, `cache_put_if` | `key`, `value` | body |
| | `ttl_ms` | the ttl flag and field. Absent and 0 stay distinct |
| `cache_put_if` | `condition` | if absent, or if version and the version |
| | `lease_token` | the lease token flag |
| `cache_get` | `key` | body |
| `cache_delete`, `cache_delete_if` | `key`, `version` | body, if version |
| `cache_value` | `value`, `version` | body; found and version flags. A present empty value and a missing one stay distinct |
| | `tenant_id`, `namespace`, `cache`, `key` | dropped. The request id already pairs the answer with its request |
| `cache_ok` | | ok |
| `cache_condition_result` | `applied`, `version`, `lease_token`, `lease_refused` | the condition result flags and body |
| `counter_add`, `counter_get` | `key`, `delta` | body |
| `counter_value` | `value` | body; present flag |
| `cache_event` | `key`, `value`, `offset`, `expires_at_millis`, `skipped_before`, `skipped_reason` | the change |
| `group_poll` | `max_records`, `wait_ms`, `consumer`, `reclaim`, `visibility_ms` | body and flags |
| `group_records` | `offset`, `payload`, `attempts`, `skipped_before`, `skipped_reason`, `publisher`, `timestamp_micros` | the record |
| | `term` | once per answer. It is the term the poll was served in, so all its records share it |
| `group_ack`, `group_nack`, `group_extend`, `group_dead_letter` | `offset`, `delay_ms`, `attempts`, `extend_ms` | body |
| `group_extended` | `visible_ms` | body |
| `not_leader` | `node_id`, `addr`, `generation` | body |
| `error` | `message`, `code`, `retry`, `detail` | body |

Optional record fields go only to a client that asked for them, as now
(`control/group.rs:920` `for_peer`), and skip counts on a cache change only to a
client that offered `EVENT_BATCH_SKIPPED`
(`handlers/cache_watch.rs:610` `cache_skip`).

No message here carries a producer id or a sequence. Those belong to publishes.
A counter add is applied again if it is retried, and an ack or nack is safe to
repeat for the reasons it is today. The binary form changes none of that. Adding
a dedup identity to a counter add is a separate feature.

A poll already returns a batch. Settles stay one offset to a frame: with the
names above, an ack is 68 bytes, or 94 with an identity. Acks waiting on different streams already share a proposal
(`queue/raft.rs:738` `write_acks`), and the client keeps that by sending
concurrent settles on separate streams (see "The client").

### What stays JSON

`cache_watch` and `cache_watch_started`, the group administration
requests (list, discard and redrive dead letters, seek, describe, delete,
configure), and every request not named above stay JSON on the same streams.
They are rare, they name what they act on, and a person reading a capture is
helped by that. They can take an op number later if one becomes hot. A new op
number needs its own negotiated bit, since a broker that has only
`EXT_BINARY_OP` would refuse it.

## Expected identity

A cache or group can be deleted and created again under the same name. A
request that carries an identity is applied only to the cache or group the
identity names. One without an identity is checked as it is today. Two requests
need the check:

- A versioned write. A durable cache's versions are its log indexes
  (`handlers/cache_watch.rs:692` `raft_never_reaches`), and a new cache starts a
  new log, so "put if version 7" can match a value in the new one.
- A settle. It names only a group and an offset.

So the broker returns an opaque identity with what the client read, and the
client sends it back.

| Identity of | Bytes | Made of | Returned in |
| --- | --- | --- | --- |
| a cache | 8 | its incarnation (`broker/metadata.rs:93` `incarnation`) | cache value and condition result, whenever they carry a version |
| a group | 25 | the stream's incarnation (8), then the group's creation token: term (8), index (8), origin (1) (`queue/entry.rs:142` `CreationToken`) | group records, whenever it has records |

A client keeps identities and does not read them. Because the identity arrives
with the value, it does not matter which pooled stream or which broker carries
the write. A group with no token yet matches no identity.

A read returns no identity when it is answered in JSON or the cache is at
incarnation 0. With a pooled client, one read may have an identity and the next
none. No identity means that read gives no check. It does not mean the cache is
the one an earlier read saw, so an application must not put an earlier identity
beside a later version.

The Rust client puts the identity beside the version in what
`cache_get_versioned`, `cache_put_if` and `cache_delete_if` return, and the two
conditional writes accept it back. A caller that passes a version alone gets no
check.

### How a broker compares

The order is the same for every request: authorize, check the cache exists,
find who serves the shard, compare the identity, apply.

**For a group request, only the broker that serves the shard compares.** Any
other broker answers `not_leader`, or `shard_unavailable` while the shard moves,
and does not look at the identity (`control/group.rs:880` `group_admit`). A
stale broker therefore cannot reject a claim that the leader would accept.

The comparison is made on the group the operation then uses, found in one
lookup:

- A replicated cache. The owner of a forward already does this
  (`forward/owner.rs:951` `other_incarnation`, then
  `cache_routing/raft.rs:95` `apply_to`). A local operation today checks only
  the term (`cache_routing/raft.rs:79` `apply`) and has to do the same.
- A cache or stream in memory. Its group admits only a generation
  (`felix-replication/src/raft/memory_group.rs:377` `admit`), and the
  incarnation sits in a separate map
  (`shards/engine.rs:273` `memory_incarnation`). The group is given its incarnation when it is opened
  and compares it itself.
- A consumer group. The token is compared under the lock the operation holds on
  the group's tracker (`queue/raft.rs:1750` `current_with`), so a seek or delete
  cannot come between the check and the operation.

For a cache, the broker holding the request also compares the expected
incarnation with the one its own route gives, before each attempt:

| Expected | The broker |
| --- | --- |
| below the route's | answers `stale_identity` and does not forward |
| above the route's | is behind: answers `shard_unavailable`, retry class `retry`, and does not forward |
| the same | applies it here, or forwards it naming that incarnation (`serving/forward.rs:382` `named_incarnation`) |

If the group or owner then serves another incarnation, the answer is also
`shard_unavailable` with `retry`: one of the two is behind, and a retry after it
catches up applies the write or gets `stale_identity`. A delete that neither
broker has heard of is not seen, as for any write today. For a read, the
identity returned is the incarnation named on the attempt that was answered.

Acks need one more step. The ack that takes the lock writes every ack queued for
the group, and a queued ack holds only its offset
(`queue/raft.rs:199` `QueuedAck`). `QueuedAck` also carries the expected token, none for a JSON ack,
and `queue/raft.rs:738` `write_acks` checks each one. One that does not match is
left out of the proposal and takes the lock itself, where it is answered
`stale_identity`.

A seek gives the group a new token, so settles from before it are refused. A
seek voids every claim, so they had nothing left to settle.

### What the client does

The client never sends a refused request again. A settle returns the stale claim
error the caller already handles. A versioned write returns `stale_identity`:
the version came from a cache that is gone.

#### When the identity cannot be sent

A stream speaks JSON when its broker is 0.8 or the client option is off. A write
or settle that carries an identity then fails before anything is sent, with a
client error saying that the connection cannot carry it. It is never sent
without the identity.

- A versioned write was not made. The application can try again once the broker
  serving it is upgraded, or pass the version alone and accept that it may reach
  a cache created again.
- A settle was not made. The record is delivered again when its claim lapses,
  which counts as another attempt.

The client attaches the identity from its latest poll of the group to each
settle. A poll that returns none clears it, so settles after that poll carry no
identity and are sent unchecked. A client that never polled the group, and settles a record another
process took, sends none.

## Authorization

Every request is authorized by the names it carries, with the same functions and
in the same order as its JSON form:

| Request | Checked |
| --- | --- |
| cache get, counter get | `CacheRead` on the key |
| cache put and delete, counter add | the action their JSON handlers check today, on the key |
| poll, ack, nack, extend, dead letter | `GroupConsume` on the group (`control/group.rs:57` `GroupConsume`) |
| cache changes | once, when the JSON `cache_watch` is handled, as today; a revocation ends the stream |

A forwarded operation carries the caller's token, and the owner authorizes it
again, as now.

A refused binary request does not close the stream. The JSON handlers close it
(`control/cache.rs:61` `Close`) because their error names no request. A binary
error does.

## Between brokers

A forwarded cache or counter operation is already a binary frame
(`felix-wire/src/internal/forward.rs:155` `ForwardCacheOp`) that names the cache
in full, and can name an incarnation. Group requests are not forwarded. Internal
frames do not change.

The check behind a forward depends on the owner making it. An owner that skips
it reports success, so the sender has to know beforehand. 0.8.0 brokers say they
check with a capability bit
(`internal/capabilities.rs:117` `RAFT_FORWARD_INCARNATION`), which nothing requires yet and no 0.8 preview has.
Whether 0.9 requires it is [to decide](#to-decide).

## The client

The Rust client keeps idle group streams for reuse, and one request has
a stream to itself until it is answered. A request takes an idle stream or opens
one, and gives it back after its answer. Polls and settles draw on the same
streams, so a waiting poll never holds up a settle.

Settles do not share a stream, for two reasons.

- The broker finishes one request before it reads the next. Acks sent on 64
  streams wait for the group's lock together and go out in a few proposals. The
  same 64 on one stream would each wait for the commit before.
- A JSON `error` or `not_leader` names no request, and `stale_claim` and
  `not_leader` are ordinary answers to a settle. With one request on a stream,
  the answer needs no matching. A `forbidden`, which closes the stream, fails
  only the request that earned it.

The binary form removes the second reason and leaves the first. Sharing would
need the broker to run settles from one stream at the same time, which is not
part of this work.

A stream is kept only after an answer that is not an `error`. One whose request
was dropped before its answer is closed, so a late answer cannot be taken for
another request's.

#### Whose streams they are

A stream is authenticated as one user. `Connection::with_identity` gives each
user a `Connection` of its own over the same QUIC connections
(`client/identity.rs:100` `event_node`). Idle streams are kept with
the QUIC connection they are on, filed under the credentials that opened them,
and a request is only ever given one opened with its own credentials and their
current token. Dropping an identity's `Connection` closes its idle streams.

A QUIC connection has credit for 1,024 streams by default
(`felix-transport/src/config.rs:11` `DEFAULT_MAX_STREAMS`), shared by every
user and by subscriptions. So the bound is on the QUIC connection: at most 64
idle streams across all identities. Past that, the one idle longest is closed,
whoever it belongs to. An idle stream also closes after a minute. While idle it
does not count toward the connection's load, so it cannot make the client open
another connection for a subscription.

When a new stream finds no credit (`connection/node.rs:197` `credit`), the
client closes the idle streams on that connection before it adds a connection
or waits. The credit comes back once the broker has closed its side.

#### Checking a stream before reuse

A stream can die while it is idle. A request written to a dead one would fail
with an unknown outcome, and a dropped connection would do that once for each
stream it held. The broker may also have ended the stream with an `error`, such
as `revoked`, which the next request would read as its own answer.

When a stream is taken, it is discarded if its QUIC connection has a
`close_reason`, or if one poll of its receive side returns anything at all:
data, the end of the stream, or an error. The broker sends nothing unasked on a
healthy stream. The client moves on to the next idle stream, and opens a new
one when none is left. A stream close to its token's expiry is discarded too.

The stream can still die between the check and the write. Then the outcome is
unknown and is reported so, as today. A `revoked` that arrives in that gap is a
correct answer, because a broker that ends a stream this way has not read the
request.

#### Bindings

The Python, Node.js and C bindings wrap the Rust client and the C# client binds
the C library. None needs code for the layout. Each has to expose the cache
identity beside the version, and the option to turn the offer off. Python and
TypeScript build `GroupRecord` values themselves
(`felix-python/src/types.rs:95` `GroupRecord`,
`felix-typescript/src/group_admin.rs:12` `GroupRecord`), so that struct keeps
its fields. A client written against `docs/protocol.md` alone keeps working in
JSON.

## Malformed input

The frame length is known before the body is read, so a bad body leaves the
stream at the start of the next frame.

- A payload shorter than 14 bytes, the extension word and operation header
  together: there is no request id to answer under, so the broker sends a JSON
  `error` and ends the stream.
- A bad body, an unknown op, an unknown flag, a contradictory pair of flags,
  invalid UTF-8, or trailing bytes: `invalid_request` under the request id, and
  the stream goes on.
- An answer op sent by a client is an unknown op to the broker, and a request op
  sent by a broker is one to the client. A client that cannot decode an answer
  ends the stream, as it does for bad JSON.
- A count is checked against the bytes left before anything is allocated
  (`client/binary.rs:75` `checked_payload_count`). The smallest group record is
  17 bytes and the smallest change is 13.
- A length is compared with what is left before it is used, and values and
  payloads are slices of the frame, not copies.

Fuzzing adds a `binary_op` target beside the five in
`crates/protocol/felix-wire/fuzz/fuzz_targets/`, with seeds and a row in the
nightly fuzz workflow. It checks that any body decodes or errors, that a
decoded operation encodes back to the same bytes, and that a count never
exceeds what the body could hold. The `frame` target gets seeds for the new
flags, and `binary_payload` checks that a batch frame with the new bit is
refused.

## Conformance

Golden vectors, written by hand from this page: each request and answer, with
and without its optional fields, and an `auth` pair with the bit.

Scenarios for the suite, which today sends raw JSON cache requests
(`suite/raw.rs:83` `run_cache`) and no raw group requests:

- the first four pairings above exchange today's bytes, and an operation frame
  that was not negotiated is refused and the stream goes on
- the same operation gives the same result in both forms, both ways round, for
  each row of the field table
- an operation frame on a uni stream ends it
- a cache deleted and created again: a versioned put and delete with the old
  identity are refused and the new cache is unchanged, on a local shard and,
  for a replicated cache, a forwarded one
- a write or settle that carries an identity, on a stream without the bit, fails
  in the client and sends nothing
- a group likewise, for each kind of settle
- a settle sent to a broker that is not the leader is answered not leader,
  whatever identity it carries (cluster suite)
- a key grant: one key allowed, another refused, stream still open
- a lease token, a conditional put that is refused, a missing key, an empty
  value, a delayed nack, a named consumer with reclaim, and skipped records
  with a reason
- each malformed case above

## Measuring the gain

The frame sizes are exact and are pinned by the vectors. What they are worth in
throughput and latency is not known, and this page does not predict it. On a
small cache write the log append and the replication round may cost far more
than the JSON.

The load generator already has cache, counter, watch and queue scenarios. Each
gets an option to turn the bit off. Runs are paired: the same build, brokers and
machine, alternating the two arms, so nothing but the encoding differs. Report
operations per second, p50 and p99 latency, broker and client CPU per operation,
and bytes on the wire per operation.

| Comparison | What it isolates |
| --- | --- |
| Group streams opened per request, against kept open, both JSON, with 1 and 64 acks in flight | the client change alone, and that acks still commit together |
| Kept open in JSON, against binary | the encoding alone |
| Cache put and get at 100 bytes and 1 KiB, in memory and replicated | names and base64, with and without a log behind them |
| Counter add | a request that is nearly all names |
| Cache watch with small values, 1 and 100 watchers | the change frame |

The release gate's cache cells use 1 KiB values, where the saving is smallest,
so a 100-byte cell is added. The work ships if the binary arm is no slower in
any cell and the small-value cells improve by more than the spread between
trials. If the encoding shows no gain beyond that spread, the client option
defaults to off and the result is recorded here.

## Slices

Each is one pull request with its tests. The broker does not advertise the bit
until slice 5, so nothing before that changes a client frame.

1. Keep group streams open in the Rust client. JSON only. Tests: a dropped
   request does not leak its answer, settles do not wait behind a poll or each
   other, and a `forbidden` fails one request. After the event connection drops
   with streams idle, the next settles succeed with no `AckLost`. A stream
   revoked while idle is discarded and its error reaches no request. Two
   identities on one connection never get each other's streams and together
   keep to the bound. A new subscription that finds no credit does not wait for
   the idle timeout. A new token is taken up. Measured on its own with 1 and 64
   acks in flight. It must not be slower at 64.
2. The codec. The bit, encoders and decoders, `stale_identity`, the split of
   accepted extension bits, vectors, the fuzz target, and the layout in
   `docs/protocol.md` marked as not yet served.
3. Caches and counters on the broker. The identity in answers, the check on
   local writes (replicated and in memory) and forwarded replicated writes, and, if decided, the capability in the
   0.9 baseline. Tests: delete and re-create, then a versioned put, on each of
   those paths, and a holder that has seen the re-creation before the owner.
4. Group operations on the broker. The identity bytes, the token check under the
   tracker lock and for each queued ack, not leader. Tests: a stale and a
   current ack queued together, where only the current one is written.
5. Cache changes, and advertise the bit. The conformance scenarios, the pairing
   tests, and the protocol page's status.
6. The client: caches, counters and watches. The offer, the identity beside the
   version, the error when it cannot be sent, and the option.
7. The client: groups, on slice 1's streams, with the identity on settles.
8. Measure and finish. The load generator option, the small-value gate cell, the
   paired runs, each binding, the user documentation, and the changelog.

Slices 1 and 2 are independent. 3 needs 2; 4 needs 3; 5 needs 4; 6 needs 5; 7
needs 1 and 6.

## Handles, later

A handle would replace the names in a request with a `u16`. It saves 20 bytes on
a cache request and 32 on a group request with the names above, more with longer
ones: 12% of a 100-byte put and 2% of a 1 KiB put.

It costs a table with limits on every control stream, open and close operations
behind a second extension bit, a binding to an incarnation that every request
checks, an authorization check at open that does not reveal which caches exist,
and reopen and retry rules in the client. The broker saves little work, since it
still authorizes every request by name. Any design has to have a non-leader
answer `not_leader` to an open and to the requests written behind it, without
comparing identities.

Handles are worth designing only if a measurement shows both:

- Names cost something. In the paired runs, the binary form with long names is
  worse than with short ones by more than the spread between trials. A handle
  removes no more than the names, so without this it cannot help.
- A prototype gets it back. Against the names form on the same build, small
  cache operations or settles gain more than that spread in throughput, p99
  latency or CPU per operation, with names of a length applications use.

## To decide

**Ship without handles?** Recommendation: yes. Most of the saving is the binary
layout: a 100-byte put is 294 bytes in JSON, 169 with names and 149 with a
handle. The cost: the issue asks for handles, each request stays 20 to 32 bytes
larger than it could be, and adding handles later means a second bit and a
second request layout to maintain.

**Should 0.9 refuse a peer that does not check incarnations?** Recommendation:
yes, if 0.8.0 is released with the check, by adding
`RAFT_FORWARD_INCARNATION` to `PeerCapabilities::BASELINE`. A 0.9 broker then
never forwards to an owner that would ignore the expected identity, and needs no
fallback. 0.9 and 0.8.0 brokers can be upgraded in any order.

The cost: a broker refuses the whole peer connection to one without the bit,
Raft included, not just forwards (`pool/connection.rs:276` `BASELINE`). A
cluster on a 0.8 preview has to upgrade to 0.8.0 before 0.9. The upgrade notes
and the refusal's message, which today says "upgrade it to 0.8", have to name
0.8.0.

The other way is to check per request: for an owner without the bit, leave the
identity out of reads and refuse a write that expects one. Previews could then
roll straight to 0.9, at the price of a second path to build and test.

In-memory caches do not depend on this. A broker refuses a forwarded cache
operation when it has no Raft member for the shard, which is always so for a
cache in memory (`forward/owner.rs:584` `runs_raft`).

## What stays open

- An ack names only an offset in the client's interface. If a process polls the
  old group, the group is replaced, and the process polls the new one, a late
  ack for an old record carries the new identity. It is refused only if the new
  group has not handed out that offset, which is today's behavior. Closing this
  needs settle calls that take the delivered record, a change to every client's
  interface. The same applies when the later poll was in JSON and the ack is
  sent with no identity.
- Incarnation 0 means a cache or stream from before incarnations, or one on a
  standalone broker. Such a cache returns no identity, so a versioned write can
  still reach one created again. Such a group's identity rests on its token
  alone.
- A watch's changes carry no identity. A client that wants a checked write after
  one reads the key first.
