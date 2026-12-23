# Binary cache, counter and group frames: design

Status: proposed, nothing is built. Tracks
[#3364](https://github.com/GetFelix/felix/issues/3364) and targets 0.9. It is
not part of the 0.8 baseline. Code references are to main at `78ae62b0f`.

Publishes and events travel as binary frames. Cache, counter and consumer group
requests are still JSON: values are base64, which adds a third, and every
request spells out its tenant, namespace and name. This design gives those
requests a binary layout, and a small number (a handle) that stands for a cache
or a group once the client has opened it.

Decided in the issue: binary frames behind a negotiated bit, with a numeric
handle after a cache or group is opened once.

## The decisions in short

- One new extension bit, `EXT_BINARY_OP` (`0x0000_0004`), selects the layout.
  No frame flag is free.
- The client picks the handle number, so it can open and use a handle in one
  write. A handle belongs to one control stream and is gone with it.
- A handle is bound to one incarnation of its cache or group. When that
  incarnation is gone the broker answers `stale_handle` and does nothing.
- A handle grants nothing. Every request is authorized with the names the
  handle stands for, and with the key for a cache.
- Frames between brokers do not change, since they are already binary. A
  handle's forward names the handle's incarnation, and 0.8 owners already check
  it ([#3998](https://github.com/GetFelix/felix/issues/3998)).
- Rare group administration, opening a watch and every other request stay JSON.
- The Rust client has to keep its group streams open for the group half to pay.
  Today each group request opens and authenticates a stream of its own.
- Handles are the larger half of the work and save 22 to 34 bytes a request.
  Whether the first version should have them is [to decide](#to-decide).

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

Decided: the new bit is `EXT_BINARY_OP = 0x0000_0004`, offered in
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
| 0.9 | 0.8 | Today's frames after `auth`. `auth` carries `client_flags_ext: 6` where a 0.8 client sends `2`; the broker answers with the bits both sides have (`quic/codec.rs:45` `negotiated_ext`), so its `auth_ok` is the one it always sent |
| 0.9, option off | 0.9 | Today's frames, `auth` included |
| 0.9 | 0.9 | Binary for the operations below, JSON for the rest |

A broker rolled back to 0.8 needs nothing special. Its connections drop, the
client authenticates again, and the bit is not in the answer, so the client goes
on in JSON. The handles went with the streams, and nothing about them is on
disk. One check is lost: a settle sent as JSON cannot name the group it expects
("The identity bytes"), so it is checked as every settle is today.

The third row's one changed number is how any bit is offered and cannot be
avoided. The 0.8 broker ignores a bit it does not know in an offer. The
conformance suite pins the frames of the first four rows byte for byte.

Decided: the client has an option that turns the offer off, and the broker has
none. The option gives measurements a JSON arm on the same build and gives an
application a way back. A broker that stopped serving the bit would gain nothing
the client option does not.

## Frame layout

Everything is big-endian. Every frame starts the same way:

```text
u32 magic, u16 version, u16 flags = 0x8000, u32 length     the 12-byte header
u32 extension word = 0x00000004
u8  op
u8  op_flags
u16 handle
u64 request_id
...  body, which runs to the end of the frame
```

That is 28 bytes before the body. An answer repeats the request's `handle` and
`request_id`. An `op_flags` bit the operation does not define is refused, for
the same reason an unknown frame flag is: it may change the body. Bytes left
over after a body of fixed shape are refused too. Fields shown in brackets are
present only when the flag beside them is set, in the order listed.

Text is UTF-8. A `str16` below is a `u16` length and that many bytes.

### Requests

| Op | Request | Flags | Body |
| --- | --- | --- | --- |
| `0x01` | open cache | none | `str16` tenant, `str16` namespace, `str16` cache, `u8` identity length, identity |
| `0x02` | open group | none | `str16` tenant, `str16` namespace, `str16` stream, `u32` shard, `str16` group, `u8` identity length, identity |
| `0x03` | close handle | none | empty |
| `0x10` | cache put | `0x01` ttl, `0x02` if absent, `0x04` if version, `0x08` lease token | [`u64` ttl_ms], [`u64` version], `u32` key length, key, then the value to the end |
| `0x11` | cache get | none | the key, to the end |
| `0x12` | cache delete | `0x04` if version | [`u64` version], then the key to the end |
| `0x13` | counter add | none | `i64` delta, then the key to the end |
| `0x14` | counter get | none | the key, to the end |
| `0x20` | group poll | `0x01` consumer, `0x02` reclaim, `0x04` visibility | `u32` max_records, `u64` wait_ms, [`u8` length, consumer], [`u64` visibility_ms] |
| `0x21` | group ack | none | `u64` offset |
| `0x22` | group nack | `0x01` delay, `0x02` attempts | `u64` offset, [`u64` delay_ms], [`u32` attempts] |
| `0x23` | group extend | none | `u64` offset, `u32` attempts, `u64` extend_ms |
| `0x24` | group dead letter | none | `u64` offset |

"If absent" and "if version" together are refused, and so is "lease token"
without one of them.

Every binary request has a request id and gets an answer. The JSON cache
messages may leave the id out, which asks for a best-effort answer and closes
the stream. A caller that wants that keeps using JSON.

### Answers

| Op | Answer | Flags | Body |
| --- | --- | --- | --- |
| `0x80` | ok | none | empty |
| `0x81` | opened | none | `u8` identity length, identity |
| `0x82` | cache value | `0x01` found, `0x02` version | [`u64` version], then the value to the end |
| `0x83` | condition result | `0x01` applied, `0x02` version, `0x04` lease, `0x08` lease refused | [`u64` version], [`u64` expires_at, `str16` token], [`str16` reason] |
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

A cache changes frame travels on the watch's own event stream. Its handle is 0
and its `request_id` is the subscription id. A watch gets them when the control
stream that opened it negotiated the bit. The broker puts the changes already
queued into one frame, up to its event batch byte limit, and never waits for
more. That covers replayed and snapshot values as well as live changes. Every
other frame on the stream stays JSON: `event_stream_hello`, and the last frames
`cache_watch_lagged`, `shard_moved` and `error`. They come at most once each,
and a reader tells them apart by the frame flags. The last frame is still
written after every change queued before it.

### Limits

- A frame obeys the limits every client frame does: 16 MiB by default, and
  64 KiB before `auth`
  (`felix-broker-service/src/config/defaults.rs:11` `DEFAULT_MAX_FRAME_BYTES`,
  `:14` `DEFAULT_PREAUTH_MAX_FRAME_BYTES`). Before `auth` nothing has been
  negotiated, so an operation frame is answered `unsupported frame flags`.
- An open frame's payload is at most 4 KiB. Longer names are answered
  `limit_exceeded`, and the client uses JSON for that cache or group.
- A consumer name is 1 to 128 bytes, as now
  (`control/group.rs:20` `MAX_CONSUMER_NAME_BYTES`).
- An identity is at most 64 bytes.
- An error message is cut to 512 bytes on a character boundary, as a publish
  ack's is (`streams/writer.rs:47` `MAX_ACK_MESSAGE_BYTES`).
- The broker caps the poll wait and the visibility as it does today
  (`control/group.rs:136` `group_max_wait_ms`), and a poll still stops reading
  after 4 MiB of payload (`queue/group.rs:12` `MAX_POLL_BYTES`).

Decided: a binary put is refused with `limit_exceeded` when the value would not
fit a JSON `cache_value` under the broker's frame limit. Without base64 a client
could store a value of about 16 MiB, and a JSON client could then never read it,
because the same value needs about 21 MiB as JSON. The limit can go when JSON
cache reads do.

### Two frames, byte by byte

A put of `hi` under `board-42/cursor/7`, on handle 1 with request id 1042, is 51
bytes:

```text
464c5831 0001 8000 00000027      header: flags 0x8000, length 39
00000004                         extension word: EXT_BINARY_OP
10 00 0001 0000000000000412      cache put, no flags, handle 1, request 1042
00000011                         key length 17
626f6172642d34322f637572736f722f37   "board-42/cursor/7"
6869                             "hi"
```

A poll for up to 32 records with a one-second wait, on handle 2, is 40 bytes:

```text
464c5831 0001 8000 0000001c      header: flags 0x8000, length 28
00000004                         extension word: EXT_BINARY_OP
20 00 0002 0000000000000412      group poll, no flags, handle 2, request 1042
00000020 00000000000003e8        max_records 32, wait_ms 1000
```

### Sizes against today's JSON

Counted in whole frames, headers included. The JSON side follows the
serializer's field order and compact form, checked against the `cache_put`,
`cache_get` and `cache_value` vectors in
`crates/protocol/felix-wire/tests/vectors/`. The names are tenant `acme`,
namespace `canvas`, cache `boards`, key `board-42/cursor/7`; and for the group,
namespace `default`, stream `jobs`, shard 0, group `workers`. Request ids have
four digits and record offsets five.

| Frame | JSON | Binary | Saved |
| --- | --- | --- | --- |
| cache put, 100-byte value | 294 | 149 | 49% |
| cache put, 1,024-byte value | 1,526 | 1,073 | 30% |
| ok | 49 | 28 | 43% |
| cache get | 133 | 45 | 66% |
| cache value, 100 bytes, with a version | 296 | 136 | 54% |
| counter add | 145 | 53 | 63% |
| counter value | 66 | 36 | 45% |
| group poll | 168 | 40 | 76% |
| group records, empty | 67 | 32 | 52% |
| group records, 1 of 100 bytes, with a term | 254 | 157 | 38% |
| group records, 32 of 100 bytes, with a term | 6,082 | 3,784 | 38% |
| group ack | 150 | 36 | 76% |
| cache change, 100-byte value | 244 | 166 | 32% |

Opening the cache costs 51 bytes and its answer 37, so the open is paid back by
the first put or get with its answer. Opening the group costs 63 and 54 when the
group already exists.

A group request today also pays for its stream. For tenant `acme` the Rust
client's `auth` is 154 bytes plus the token, and `auth_ok` is about 130. Next
to that, the frame itself is the smaller part, which is why the client half
matters.

### Where each current field goes

| JSON message | Field | New place |
| --- | --- | --- |
| every request | `tenant_id`, `namespace`, `cache` or `stream`, `shard`, `group` | the open frame; the handle after that |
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

A poll already returns a batch. Settles stay one offset to a frame, at 36 bytes
each. Acks waiting on different streams already share a proposal
(`queue/raft.rs:738` `write_acks`), and the client keeps that by sending
concurrent settles on separate streams (see "The client").

### What stays JSON

Decided: `cache_watch` and `cache_watch_started`, the group administration
requests (list, discard and redrive dead letters, seek, describe, delete,
configure), and every request not named above stay JSON on the same streams.
They are rare, they name what they act on, and a person reading a capture is
helped by that. They can take an op number later if one becomes hot. A new op
number needs its own negotiated bit, since a broker that has only
`EXT_BINARY_OP` would refuse it.

## Handles

### Scope and numbering

Decided: a handle belongs to one control stream. Authentication, revocation and
request order are all per stream, and a client that takes up a new token moves
to a new stream and must already forget what it declared on the old one
(`connection/renewal.rs:113` `forget`). A handle shared by a connection would
outlive the credential it was opened under.

Decided: the client chooses the number, from 1 to 1,024. Because the broker
reads a stream in order, the client can write the open and the first request
together and pay no extra round trip. A number the broker assigned would cost
one. Handle 0 names nothing and is refused. A closed or stale number may be
opened again.

A stream holds at most 1,024 handles, and a connection at most 4,096 across its
streams. Their names together take at most 1 MiB on a connection, which is 256
bytes for each. The count alone would allow 16 MiB, since an open may be 4 KiB.
The broker does not cap a principal's connections, so this bounds one
connection and not the broker. It is small beside what a connection may already
make the broker buffer, which by default is at least one whole frame of 16 MiB
(`felix-broker-service/src/config.rs:399` `pub_recv_windows`). Past any of the
three an open is answered `limit_exceeded`. The client closes the handle it has
used least recently, and falls back to JSON if that does not help.

Decided: after a refused open the number names nothing, whatever the reason and
whatever it named before. Opening a number that is in use is refused with
`invalid_request`, and the handle that was there is dropped. The client may have
written requests behind the open that are meant for the new name. If the old
handle survived, a put meant for one cache would land in another. Those requests
are answered `stale_handle` and are not applied.

### What a handle is bound to

The broker keeps, for each handle, the names from the open frame and which
incarnation of the cache or group they stood for. Every request compares that
with what is there now. If they differ, or nothing is there, the answer is a new
error code, `stale_handle` (number 21, retry class `retry`), and nothing is
applied. The broker never looks the names up again to find a replacement.

#### Caches

Each registered cache has an incarnation, and a cache deleted and created again
gets a new one (`broker/metadata.rs:93` `incarnation`). Incarnation 0
is the exception: it means a cache from before incarnations, or one on a
standalone broker, and such a name can be created again at 0
(`broker/cache_incarnation.rs:315` `incarnation`). So the broker also draws a
number, kept in memory, each time a name goes from unregistered to registered,
and a handle to a cache at incarnation 0 is bound to that number as well.

The cache can be replaced between the registry check and the operation. So the
incarnation has to be compared with the group the operation is about to use,
found in one lookup. The owner of a forward does this already, for reads as well
as writes: it looks the group up once, compares its incarnation with the one the
forward names (`forward/owner.rs:951` `other_incarnation`), and applies the
operation to that same group (`cache_routing/raft.rs:95` `apply_to`).

```mermaid
flowchart LR
    C[Client] -->|"handle 1, key"| B[Broker holding the handle]
    B -->|"the shard is here"| L["Look the group up once,<br/>compare incarnations, apply"]
    B -->|"the shard is elsewhere:<br/>names and the handle's incarnation"| O["Owner: look the group up once,<br/>compare incarnations, apply"]
    L -->|"not the same"| R["Look at the registry"]
    O -->|"not the same"| R
    R -->|"cache gone or replaced"| S[stale_handle]
    R -->|"unchanged: a broker is behind"| U["shard_unavailable, retry"]
```

Two things are left for handles:

- Today a forward names the incarnation its route gives
  (`serving/forward.rs:382` `named_incarnation`). A handle's operation names the
  one the handle is bound to, because the route may already be the new cache's.
- A local operation finds the group by name and compares only its term
  (`cache_routing/raft.rs:79` `apply`). For a handle it does what the owner
  does. A cache in memory has no term, so its incarnation is compared under the
  lock the operation takes.

On a refusal, the broker holding the handle looks at its registry again before
it sends the forward another time. If the cache is gone or replaced there, it
answers `stale_handle`. If not, one of the two brokers has not caught up, and
it answers `shard_unavailable` with retry class `retry`.

A cache at incarnation 0 has only the check on the broker the client is
connected to, against the number kept in memory. That broker learns of a delete
and re-creation from its feed, or, on a lone broker, when it happens. A request
that reaches it before then can land in the new cache, including one sent after
the re-creation. A JSON request for such a cache has the same limit.

#### Groups

A group handle is bound to the incarnation of the stream, which is compared
with the shard's group in the lookup that finds it, and to the consumer group's
creation token (`queue/entry.rs:142` `CreationToken`). Every member of the
shard holds the token in its group table (`queue/table.rs:29` `cre`), so it
survives a change of leader. A group's writes already carry it, and a write
whose token no longer matches is dropped when it is applied
(`queue/table.rs:278` `stale`). The handle check runs under the lock that the
operation holds on the group's tracker (`queue/raft.rs:1750` `current_with`),
so a seek or delete cannot come between the check and the operation.

Acks need one more step. The ack that takes the lock writes every ack queued
for the group, and a queued ack holds only its offset
(`queue/raft.rs:199` `QueuedAck`). Checking the token of the ack that holds the
lock would let the others through unchecked. Decided: `QueuedAck` carries the
token its handle expects, none for a JSON ack, and
`queue/raft.rs:738` `write_acks` checks each one. One that does not match is
left out of the proposal and told to ask again, as an ack that cannot be taken
is today. It then takes the lock itself and is answered `stale_handle`.

A waiting
poll checks again on each pass, so one that waits across a delete is answered
`stale_handle`.

A group may not exist when it is opened, since its first poll creates it. The
handle is then bound when a poll first hands out a record, which is when the
creation is written (`queue/raft.rs:252` `created`). Until then an empty poll
leaves it unbound.

A settle on an unbound handle is refused with `stale_handle` and does nothing,
even if a poll on another stream has created the group since. No record was
handed out under what the handle names, and binding it at that point could bind
it to a group other than the one the record came from.

A seek also gives the group a new token, so it makes open handles stale. A seek
voids every claim, so the settles that are refused had nothing left to settle. A
poll pays one more round trip.

### The identity bytes

A client settles records on a different stream from the one it polls on,
because a waiting poll holds its stream. A settle stream's handle might be
opened after the group was deleted and created again, and an old ack would then
reach the new group.

Decided: the broker returns the incarnation as opaque bytes, in the opened
answer and in the group records answer that binds the handle. An open may name
the identity it expects, and is answered `stale_handle` if the cache or group
is not that one. A cache's identity is its incarnation (8 bytes). A group's is
the stream's incarnation, then the token's term, index and origin (25 bytes). A
client must not read meaning into them. The in-memory number for incarnation 0
is not sent, because another broker or a restart would not know it.

### What the client does with a stale handle

The application names a cache or group in each call and never sees a handle, so
the client opens a new one and decides what may be sent again.

| Request | After `stale_handle` |
| --- | --- |
| get, put, delete, put if absent, counter add and get, group poll | Reopen and send once more. The refused request did nothing, and the call names the cache or group, not an incarnation of it |
| put or delete if version | Reopen. Send again only if the identity is the same and its incarnation is not 0. Otherwise return the error: the version came from a cache that is gone |
| ack, nack, extend, dead letter | Reopen expecting the identity the last poll returned. If that is refused, return the stale claim error the caller already handles. Never send it to the new group. A client that never polled the group, and settles a record another process took, holds no identity: it opens without one and sends once |

### Reconnects, moves and permission changes

| Event | What happens |
| --- | --- |
| The connection or stream is lost | Its handles are gone. The client opens them again on the next stream as it needs them. A request in flight has an unknown outcome, as today |
| The cache or group is deleted | `stale_handle`; opening it again answers `not_found` for a cache |
| It is deleted and created again | `stale_handle`; opening it again binds the new one |
| A cache shard moves or changes leader | Nothing. A handle does not say who owns a shard. Each request is routed by its key, here or to the new owner |
| A group shard moves or changes leader | The old leader answers `not_leader` with the owner. The client opens the group there, with the identity it holds |
| A new token | The client moves to a new stream and opens its handles there |
| The credential is revoked or expires | The broker ends the stream, and the handles with it (`streams/control.rs:166` `revoked`) |

### Authorization

Decided: every request is authorized when it is handled, by the same functions
and in the same order as its JSON form. The handle supplies the tenant,
namespace and names, and the stream's credential supplies the grants. This
cannot be done once at open: a grant may cover one key or a prefix of keys in a
cache, so the answer depends on the request.

| Request | Checked at each request |
| --- | --- |
| cache get, counter get | `CacheRead` on the key |
| cache put and delete, counter add | the action their JSON handlers check today, on the key |
| poll, ack, nack, extend, dead letter | `GroupConsume` on the group (`control/group.rs:57` `GroupConsume`) |
| cache changes | once, when the JSON `cache_watch` is handled, as today; a revocation ends the stream |
| open cache | some cache grant that could cover a key of this cache |
| open group | `GroupConsume` on the group |

The checks at open exist so that opening does not tell a principal which caches
exist. A principal without a grant gets `forbidden` whether or not the name
exists. Passing them allows nothing later. The cache check needs a new question
on the permission matcher, because
`felix-authz/src/matcher.rs:97` `allows_cache_keys` asks about one key or
prefix.

A forwarded operation carries the caller's token, and the owner verifies and
authorizes it again, as now.

Decided: a refused binary request does not close the stream. The JSON handlers
close it because their error names no request, so a client could not tell which
one failed. A binary error names it, and other handles on the stream should not
pay for one refusal.

## Between brokers

A forwarded cache or counter operation is already a binary frame
(`felix-wire/src/internal/forward.rs:155` `ForwardCacheOp`), negotiated between
brokers by its own capability set
(`internal/capabilities.rs:12` `PeerCapabilities`). It names the cache in full.
Group requests are not forwarded.

Decided: internal frames do not change, and a handle never leaves the broker
that holds it. A handle shared between brokers would add state to every peer
connection to save about 30 bytes, and the owner needs the names to authorize.

A handle's promise behind a forward depends on the owner making the check. An
owner that skips it reports success, so the sender has to know beforehand. Every
0.8.0 broker makes it and says so with a capability bit
(`internal/capabilities.rs:117` `RAFT_FORWARD_INCARNATION`), which nothing
requires yet. Decided: 0.9 adds the bit to `PeerCapabilities::BASELINE`, which a
broker already requires of every peer it connects to
(`pool/connection.rs:276` `BASELINE`). A 0.9 broker then never forwards to an
owner without the check, and it serves the new layout beside 0.8.0 brokers with
no upgrade order. The price is that an early 0.8 preview, which has no such bit,
cannot share a cluster with 0.9. It has to go to 0.8.0 first, and the upgrade
notes have to say so.

## The client

Cache workers fit as they are. Each worker owns a stream, so it keeps the
handles for that stream and clears them when the stream is replaced.

Decided: the Rust client keeps idle group streams for reuse, and one request has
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
need the broker to run settles from one stream at the same time, which would
also put handle opens and closes out of order with them. It is not part of this
work.

A stream is kept only after an answer that is not an `error`. One whose request
was dropped before its answer is closed, so a late answer cannot be taken for
another request's.

#### Whose streams they are

A stream is authenticated as one user. `Connection::with_identity` gives each
user a `Connection` of its own over the same QUIC connections
(`client/identity.rs:100` `event_node`). Decided: idle streams are kept with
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

Decided: when a stream is taken, it is discarded if its QUIC connection has a
`close_reason`, or if one poll of its receive side returns anything at all:
data, the end of the stream, or an error. The broker sends nothing unasked on a
healthy stream. The client moves on to the next idle stream, and opens a new
one when none is left. A stream close to its token's expiry is discarded too.

The stream can still die between the check and the write. Then the outcome is
unknown and is reported so, as today. A `revoked` that arrives in that gap is a
correct answer, because a broker that ends a stream this way has not read the
request.

#### Handles on these streams

Each stream has its own handles, so a group is opened once on each stream that
serves it. Taking the stream used last keeps that number near the application's
own concurrency. This comes before the binary frames and is measured apart from
them.

The Python, Node.js and C bindings wrap the Rust client and the C# client binds
the C library, so all four get the change when they are rebuilt, with no code
for the layout. Python and TypeScript build `GroupRecord` values themselves
(`felix-python/src/types.rs:95` `GroupRecord`,
`felix-typescript/src/group_admin.rs:12` `GroupRecord`), so that struct keeps
its fields. The option to turn the offer off is added to each binding's client
options. A client written against `docs/protocol.md` alone keeps working in
JSON.

## Malformed input

The frame length is known before the body is read, so a bad body leaves the
stream at the start of the next frame.

- A payload shorter than 16 bytes, the extension word and operation header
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
refused. The handle table gets a property test on the broker: random opens,
closes, uses, deletes and re-creations against a small model, asserting that no
request is ever applied to an incarnation its handle was not opened for.

## Conformance

Golden vectors, written by hand from this page: each request and answer, with
and without its optional fields, and an `auth` pair with the bit.

Scenarios for the suite, which today sends raw JSON cache requests
(`suite/raw.rs:83` `run_cache`) and no raw group requests:

- the first four pairings above exchange today's bytes, and an operation frame
  that was not negotiated is refused and the stream goes on
- the same operation gives the same result in both forms, both ways round:
  written in JSON and read in binary, and the reverse, for each row of the
  field table
- open and use in one write; a failed open with a request behind it; a number in
  use opened for another cache, with a put behind it that reaches neither; close
  and reopen; both limits
- a settle on an unbound handle is refused
- an operation frame on a uni stream ends it
- a cache deleted and created again, and a group likewise: the old handle is
  refused and the new cache or group is unchanged
- a settle whose identity is out of date is refused
- a key grant: one handle, one key allowed, another refused, stream still open
- revocation ends the stream and its handles
- a group handle on a broker that is not the leader answers not leader; a cache
  handle keeps working while its shard moves (cluster suite)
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
trials. If the encoding shows no gain beyond that spread, the bit stays off by
default and the result is recorded here.

## Slices

Each is one pull request with its tests. The broker does not advertise the bit
until slice 5, so nothing before that changes a frame on the wire.

1. Keep group streams open in the Rust client. JSON only. Tests: a dropped
   request does not leak its answer, settles do not wait behind a poll or each
   other, and a `forbidden` fails one request. After the event connection drops
   with streams idle, the next settles succeed with no `AckLost`. A stream
   revoked while idle is discarded and its error reaches no request. Two
   identities on one connection never get each other's streams and together
   keep to the bound. A new subscription that finds no credit does not wait for
   the idle timeout. A new token is taken up. Measured on its own with 1 and 64
   acks in flight. It must not be slower at 64.
2. The codec. The bit, encoders and decoders, `stale_handle`, the split of
   accepted extension bits, vectors, the fuzz target, and the layout in
   `docs/protocol.md` marked as not yet served.
3. Handles and cache operations on the broker. The table and its limits, the
   handle's incarnation named on a forward and checked on a local operation,
   the capability in the 0.9 baseline, caches and counters, the matcher
   question for opens. Tests: the property test, and delete and re-create with
   a put and a get behind it, on a local and a forwarded shard, on Raft and in
   memory; and that a 0.9 broker does not connect to a peer without the
   capability.
4. Group operations on the broker. Binding, the identity bytes, the token
   check under the tracker lock and for each queued ack, not leader. Tests: a
   stale and a current ack queued together, where only the current one is
   written.
5. Cache changes, and advertise the bit. The conformance scenarios, the
   pairing tests, and the protocol page's status.
6. The client: caches, counters and watches. The offer, handles per worker,
   the retry rules, and the option.
7. The client: groups, on slice 1's streams, with the identity rule for
   settles.
8. Measure and finish. The load generator option, the small-value gate cell,
   the paired runs, each binding's option and tests, the user documentation, and
   the changelog.

Slices 1 and 2 are independent. 3 needs 2; 4 needs 3; 5 needs 4; 6 needs 5; 7
needs 1 and 6.

## To decide

**Do handles belong in the first version?** The issue asks for them, and the
page above designs them. What it did not compare is a binary frame that carries
the names each time:

| Frame | JSON | Binary with names | Binary with a handle |
| --- | --- | --- | --- |
| cache put, 100-byte value | 294 | 171 | 149 |
| cache put, 1,024-byte value | 1,526 | 1,095 | 1,073 |
| cache get | 133 | 67 | 45 |
| counter add | 145 | 75 | 53 |
| group poll | 168 | 74 | 40 |
| group ack | 150 | 70 | 36 |

Answers are the same with names or handles, because an answer names nothing in
either. So most of the saving is the binary layout. The handle saves a further
22 bytes a cache request and 34 a group request with these names, more with
longer ones.

What the handle costs is most of this page: a table and its limits on every
stream, a new error code, the client's retry rules, opens to authorize without
telling what exists, and the identity bytes. It saves the broker little work,
since each request is still authorized by name. It does give one thing besides
bytes, which is that a settle or a versioned put cannot reach a cache or group
that was created again under the same name. A request with names could carry the
expected identity as an optional field and give the same.

Recommendation: ship the names form first, as handle 0 with the names at the
start of the body, and measure it. Add handles behind a second extension bit if
the paired runs show that they gain more than the spread between trials. If the
maintainers would rather keep handles in the first version, the page stands as
it is.

**Should 0.9 refuse a peer that does not check incarnations?** Recommendation:
yes, as "Between brokers" says. The other way is to refuse the new layout while
any peer lacks the bit, which leaves the weaker check in place for JSON.

## What stays open

- An ack names only an offset in the client's interface. The client attaches
  the identity of its latest poll of that group. If a process polls the old
  group, the group is replaced, and the process polls the new one, a late ack
  for an old record carries the new identity. It is refused only if the new
  group has not handed out that offset, which is today's behavior. Closing this
  needs settle calls that take the delivered record, which is a change to every
  client's interface.
- Incarnation 0 has gaps. The window described under "What a handle is bound
  to" remains for caches and streams that have no incarnation. So does the
  settle case on a standalone broker whose stream is deleted and created again,
  if the new group happens to get the same token.
- The limits of 1,024 and 4,096 handles are a judgment. An application with
  more caches in use than that keeps working through closes and JSON, but
  slower.
