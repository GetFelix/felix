# Broker-internal forwarding protocol

The protocol brokers speak to each other. Separate from the client protocol in
`docs/protocol.md`, and deliberately not a superset of it.

## Why it is a separate protocol

A client frame and an internal frame must never be mistaken for one another. A
client that could send `ForwardPublish` could write to a shard on a broker that
never checked ownership; a broker that accepted client frames on its internal
listener would treat a peer as an authenticated publisher.

Three things keep them apart, and only the first is a wire concern:

1. **A distinct magic.** `FLXI` rather than `FLX1`, so a frame from one side
   fails to decode on the other rather than parsing into something plausible.
2. **A distinct listener.** Internal traffic arrives on the broker-internal QUIC
   role, never the client one. The two bind different ports, and startup refuses
   a configuration where they share one. Both internal endpoints negotiate the
   `felix-internal/1` ALPN and the client-facing role negotiates none, so a
   client pointed at the internal port has no protocol in common with it and TLS
   refuses the handshake before a frame is read, and before any broker state
   is touched.
3. **A distinct credential.** Peer authentication is mTLS between brokers, with
   the certificate's name checked against the node id in both directions, when
   `FELIX_INTERNAL_TLS_CERT`, `_KEY` and `_CA` are set.

The magic alone is not security. It is what makes a misdirected connection fail
loudly instead of quietly.

## Framing

```
+--------+---------+------+--------+---------+
| magic  | version | kind | length | body    |
| u32    | u16     | u16  | u32    | length  |
+--------+---------+------+--------+---------+
```

Big-endian throughout, matching the client protocol.

`kind` is a message discriminant, not a flag set. The client protocol uses flag
*bits* because they modify one payload layout; here each kind **is** a layout, and
an enum makes "unknown kind" a single unambiguous check.

**An unknown kind is refused, never interpreted.** Same reasoning as the client
protocol's unknown flag bits: the kind selects how to read the body, so ignoring
one means confidently misparsing it.

The refusal is not fatal. The receiver reads the body (the frozen header says
how long it is) and answers `UnsupportedKind` against the correlation id, then
carries on with the next frame. That distinction is what makes *adding a kind*
an additive change: these streams are long-lived and multiplex every in-flight
request to a peer, so dropping one on an unrecognised frame would turn "the peer
is newer than me" into "every request in flight to that peer failed", and make
every protocol addition a cutover.

It rests on one invariant: **every body begins with its correlation id, and
nothing may be added before it.** Without that the refusal could not be matched
to the request that caused it, and closing the connection would be the only
option left. `every_body_begins_with_its_correlation_id` holds every kind to it.

A frame that is not *ours* is still fatal: a wrong magic, or a version this
build does not speak. There is nothing to step over, because the bytes are not
laid out the way the reader assumes, so its length field means nothing.

### Handshake

The first message on a connection is `Hello`, answered by `HelloOk`. Both carry
a node id.

A listener serves nothing else until a `Hello` is accepted, and closes a connection that has not said `Hello` within 10 seconds (close code 7). Any other request
before one is refused with `Unauthorized` and the connection is closed with
code 6. The certificate shows only that the peer holds one from the CA; the
`Hello`, checked against that certificate, binds the connection to one node
id, and every request after it is answered as that node's. The binding is
fixed: a later `Hello` naming another node is refused and closes the
connection with code 3. A frame kind the listener does not know is still
answered `UnsupportedKind` before a `Hello`, so a newer dialler's greeting can
fall back to an older one.

Raft messages that name their sender (vote, pre-vote, append, snapshot,
leader transfer and a written position) are refused, as unreachable, when
the named member's broker is not the connection's node id. A read index names
no sender. Every Raft message is then refused, also as unreachable, unless its
sender (for a read index, any copy of the connection's broker) is a voter or
learner of the receiving member's effective or committed membership. A member
that holds no membership yet, a new or wiped copy waiting for its first
append, takes the message only from a broker in the group now: named by the
control plane's placement or target, or a voter the group's leader last
reported for the epoch. Any member also takes one from a broker the placement
or target names now, so a member that missed the change adding a new member
still hears from it once it leads. Both hold only while the broker's feed of
the control plane answered within the last minute. A message for a group this
broker has no member of is answered that there is no such member, or that a
re-form stopped the copy it names. One for another copy of a member it does
run is answered with that member's copy id, and only to a sender of the group.

It exists for *when* a mismatch is found, not for what is found. Every frame
already carries the version, so a mismatched peer would be rejected on its first
request either way, but that request would be a real forwarded publish, which
then has to be failed and retried. Doing it at connect makes the connection
unusable before anything is riding on it.

The node ids make one further check possible: the caller compares `HelloOk`
against the node id it dialled. An address the catalog has since reassigned
answers with a different id, which is a connection to the wrong broker whether
or not it would have served the request.

Either end that closes an internal connection says why with an application close
code. A peer acts on the code, never the reason text.

| Code | Meaning |
|------|---------|
| 0 | No fault: the broker is shutting down, or the dialler is done with the connection. |
| 1 | The connection did not negotiate the internal ALPN. |
| 2 | The listener is at its inbound connection limit. |
| 3 | The `Hello` named a node the certificate does not, or another node than the connection is bound to. |
| 4 | The responder registered a new incarnation. |
| 5 | The peer's certificate passed its `notAfter`. Either side may send it. |
| 6 | A request came before the `Hello` was accepted. |
| 7 | No `Hello` within 10 seconds. |

The hybrid engine's replication, fence, seal and election kinds are retired;
a peer that still sends one is refused as "Retired numbers" describes.

### Capabilities

A build that has something to offer beyond the base protocol says so in the
handshake. The caller sends `HelloCapable` (kind 27), which is `Hello` followed
by a `u64` of capability bits, and a responder that knows the kind answers
`HelloCapableOk` (kind 28), `HelloOk` followed by its own bits.

Every 0.8 broker offers a baseline as a listener, whatever its configuration:
`FORWARD_OFFSETS`, `PING`, `FORWARD_INCARNATION`, `RECORD_HEADERS`,
`SEQUENCED_FORWARDS`, `PLAIN_SEQUENCED_FORWARDS` and
`RECORD_SEQUENCED_FORWARDS`. The caller closes the connection to a peer whose
answer lacks any of them, and to one that refuses kind 27 as `UnsupportedKind`,
which only a build from before capabilities does. So nothing that needs a
baseline bit has a fallback for an older owner. A listener still answers a plain
`Hello` with the plain `HelloOk`, byte for byte as before, and notes that caller
as having no capabilities.

Each bit says a peer answers some request. None changes how a body is read, so a
bit this build does not know is carried and never asked about, rather than
refused as an unknown client flag is. The pool refuses to send a request whose
bit the peer did not offer (`PeerError::Unsupported`), and nothing is written.
Both ends note what the other offered, the dialler from the answer and the
listener from the offer, because a leader deciding what its replicas can do may
never have dialled the one that shipped to it.

| Bit | Name | The peer |
| --- | --- | --- |
| `1 << 3` | `FORWARD_OFFSETS` | answers `ForwardPublishOk` with the offsets the batch landed at, and with the empty range `1..=0` for a stream with no log |
| `1 << 7` | `PING` | answers `Ping` with `Pong` (see "Pinging a leader") |
| `1 << 10` | `STORAGE_IDENTITY` | answers a `HelloCapable` that offers this bit with its storage identity (see "Storage identity" below) |
| `1 << 11` | `NODE_INCARNATION` | answers a `HelloCapable` that offers this bit with its node incarnation, and closes the connection once that changes (see "Node incarnation" below) |
| `1 << 12` | `LANE_RENEWAL` | offered by a caller: it replaces a request stream it gets no answer on, so the listener may drop a stream whose in-order handler overran (see "The transport") |
| `1 << 13` | `FORWARD_INCARNATION` | reads a forwarded publish or cache op inside an `Incarnated` frame, and refuses one whose incarnation is not the one it serves the shard for (see "Naming the stream incarnation") |
| `1 << 17` | `RECORD_HEADERS` | reads `HeaderedForwardPublish`, a forward whose records carry their key-and-headers block. A forward holding a block goes only to a peer that offered it |
| `1 << 18` | `SEQUENCED_FORWARDS` | reads `SequencedForwardPublish` and applies it as the named producer's idempotent batch, answering a batch its log already holds with that batch's offsets (see "A forward that names its producer"). It goes only to a peer that offered both this and `RECORD_HEADERS` |
| `1 << 19` | `REFUSAL_REASONS` | offered by a caller: it reads a `ReplicateError`'s reason fields, so a refusal to it carries them after the detail (see "Refusal reasons" under "Errors") |
| `1 << 23` | `RAFT` | answers `Raft` for the per-shard Raft groups it holds (see "Raft messages"). Offered only by a listener that runs the group runtime; a peer without it is never sent a Raft message |
| `1 << 25` | `PLAIN_SEQUENCED_FORWARDS` | reads `PlainSequencedForwardPublish`, a sequenced forward whose records carry no key-and-headers block (see "A forward that names its producer"). Offered with `SEQUENCED_FORWARDS`; the frame goes only to a peer that offered both |
| `1 << 26` | `RECORD_SEQUENCED_FORWARDS` | reads `RecordSequencedForwardPublish`, a sequenced forward whose records each take their own sequence from the one named (see "A forward that names its producer"). A Raft leader proposes them together in one proposal and answers once all commit. An MQTT listener on a member of the shard's group sends a batch that way only to a leader that offered it, and record by record otherwise |
| `1 << 28` | `RAFT_BEATS` | reads a Raft body that holds many groups' heartbeats (message 9, "Heartbeats together" under "Raft messages") and answers it with one result per heartbeat, in order. Offered with `RAFT` by every listener that runs the group runtime; to a peer without it each heartbeat goes on its own, byte for byte as before |
| `1 << 27` | `CLIENT_CERTS` | reads a forward wrapped in `ClientCertified` and checks the client's certificate chain against its own client CA (see "Client certificates across a forward"). Offered only by a broker with `FELIX_TLS_CLIENT_CERT_BIND_SUBJECT=true`; a forward goes in the envelope only to a peer that offered it |
| `1 << 30` | `RAFT_BASE_PULL` | answers a base pull (message 11 under "Raft messages"): the learner of a re-formed stream group asks a voter for the base entries below the gap, which the gap snapshot does not carry. Offered with `RAFT`; a learner asks only a voter that offers it. A start past the base, or a copy with no base, is refused as unreachable |
| `1 << 29` | `RAFT_LAYOUTS` | answers a `HelloCapable` that offers this bit with the Raft body layouts it reads, when it offers `RAFT` (see "Raft layouts" below). Every current broker offers the bit when it dials |
| `1 << 31` | `RAFT_CONTROL_PORT` | answers a `HelloCapable` that offers this bit with the port of its Raft control listener, when it has one (see "Raft control listener" below). Offered by a broker that would send heartbeats and votes there |
| `1 << 32` | `RAFT_FORWARD_INCARNATION` | compares the incarnation a forward names with the Raft group it serves the forward through. A peer with `FORWARD_INCARNATION` alone reads the name and may ignore it on a Raft shard, as the 0.8 previews do. Every 0.8.0 listener offers it. It is not in the baseline and no request needs it, so a cluster can roll from a preview; a later release can require it |
| `1 << 33` | `RAFT_READ_POINT` | answers a read point (message 12 under "Raft messages"): the entry a follower must have applied before it reads, with the offset that entry ends at. Offered with `RAFT`. A follower of a stream group whose leader lacks it leaves the read to the leader |

The bits the hybrid engine used are retired and never offered again. They
are listed under "Retired numbers".

#### Storage identity

Every broker has a storage identity: 16 random bytes in `<data dir>/storage-id`,
which a clean restart keeps and a wiped or replaced data directory changes, as
does a start after a crash under `Periodic` or `None` fsync (see "Group and
member identity" in `docs/per-shard-raft.md`).

It travels on `HelloCapableOk`, as 16 bytes after the capability bits, and only
when those bits include `STORAGE_IDENTITY`:

```text
u64 correlation_id | str node_id | u64 bits | [16 bytes identity, if bits has 1 << 10]
```

A responder sets the bit and appends the bytes only when the caller offered the
bit, so a caller that predates it gets the same bytes it always did. A decoder
reads the 16 bytes only when the bit is set, and refuses a body with the bit set
and the bytes missing, or with bytes and no bit. Every current broker offers the
bit when it dials; a peer that gives no identity is read as having none.

#### Node incarnation

A broker's node incarnation is the number the control plane gives it at each
registration. Every restart registers again, so it names one process, where the
storage identity names one data directory.

It travels on `HelloCapableOk` after the identity, and only when the bits
include `NODE_INCARNATION`: a byte, 1 followed by the incarnation, or 0 alone
for a broker that has not registered yet. Incarnation 0 is a node's first
registration, so the byte is what tells the two apart.

```text
u64 correlation_id | str node_id | u64 bits | [16 bytes identity, if bits has 1 << 10]
  | [u8 registered | u64 incarnation if registered = 1, if bits has 1 << 11]
```

As with the identity, a responder sets the bit only when the caller offered it,
so a caller that predates it reads the bytes it always did, and a decoder
refuses a body where the bit and the bytes disagree, or a first byte other than
0 or 1.

A caller learns the incarnation once, at the handshake. When the responder
registers again, as it does at startup and after the control plane marked it
down, it closes every connection it answered with another value (application
close code 4), and the caller learns the new one by dialling again. Every
current broker offers the bit when it dials.

#### Raft layouts

A listener that runs the Raft group runtime states which Raft body layouts
it reads and answers in (see "Raft messages"), so a caller can tell before
sending whether the two share one. It travels on `HelloCapableOk` after the
incarnation, and only when the bits include `RAFT_LAYOUTS`: the lowest and
highest layout, inclusive.

```text
u64 correlation_id | str node_id | u64 bits | [16 bytes identity, if bits has 1 << 10]
  | [u8 registered | u64 incarnation if registered = 1, if bits has 1 << 11]
  | [u8 lowest | u8 highest, if bits has 1 << 29]
```

A responder sets the bit only when the caller offered it and it runs the
runtime, so a caller that predates the bit reads the bytes it always did. A
decoder refuses a body where the bit and the bytes disagree, a range that
starts at 0 or ends below its start, and any byte after the range: the
handshake fails rather than guessing at a layout.

Every build today reads and writes one layout, so the range it states is
that one layout. A sender whose layout is outside the peer's range sends no
Raft message and tells Raft the member is unreachable, with a reason naming
both; the broker logs it and counts the refused send in
`felix_broker_raft_peer_refusals_total{reason="layout"}`. The range is what
lets a later build that reads two layouts pick one its peer reads. A peer
that offered `RAFT` without `RAFT_LAYOUTS` predates this field and is read
as reading layout 6 only. That reading is frozen. If it is wrong, the peer
still refuses the body at its first byte, so nothing is misread.

#### Raft control listener

Where stream groups have no group threads of their own but the cache group
does (four to seven cores), a broker binds a second internal listener on the
same address and a free port, with its endpoint and handlers on a runtime of
their own (`node/cluster.rs`, `raft_control_runtime`). The QUIC I/O runtime
pool does not take it, even when the pool is on, and it is not counted in
the pool's size. It serves what the
first listener serves, to the same peers, under the same mTLS and `Hello`
rules. Its port travels on `HelloCapableOk` after the layouts, and only when the
bits include `RAFT_CONTROL_PORT`: the port the first listener bound, then
the control listener's port.

```text
u64 correlation_id | str node_id | u64 bits | [16 bytes identity, if bits has 1 << 10]
  | [u8 registered | u64 incarnation if registered = 1, if bits has 1 << 11]
  | [u8 lowest | u8 highest, if bits has 1 << 29]
  | [u16 listener port | u16 control port, if bits has 1 << 31]
```

A responder sets the bit only when the caller offered it and it has the
listener. A decoder refuses a body where the bit and the bytes disagree.

A caller with a control runtime of its own sends its cache groups' Raft
heartbeats (single or batched apart from stream groups'), votes, pre-votes,
leadership transfers and read indexes to the control port, at the address it
dialled, over a connection whose endpoint is bound on that runtime. Stream
groups' messages, appends that carry entries, written reports, snapshots,
base pulls and every forward stay on the first listener, beside the groups
and fanout they feed. A stream group's tasks run on the broker runtime
anyway, and in the lease canary (#3808) moving its heartbeats as well
slowed appends and cache writes. It uses the control connection only once
it is up: the first such message to a peer goes over the first listener and
queues a dial in the background.

It also uses it only while two things hold. Otherwise these messages go
over the first connection too.

- The broker runtime runs. A task on it stamps the time every 100 ms, and
  the latest stamp must be no older than the peer deadline (`peer_deadline`,
  800 ms by default). A runtime 100 to 400 ms behind under load, as in
  #3808, still passes.
- The data path to that peer is not stuck. A request to it that is not one
  of these control messages (an append, a forward) must not have waited
  longer than the request timeout (`FELIX_INTERNAL_REQUEST_TIMEOUT_MS`, 5 s
  by default) with no answer from the peer in that time. A peer with
  nothing outstanding passes, so a broker that sends a peer only
  heartbeats keeps them on the control connection. A failed request does
  not count as an answer.

The windows differ on purpose. A stalled broker runtime shows in the stamp,
so that check is tight. A request owed for longer than the peer deadline is
normal under load: lag at both ends, a forward waiting on the owner's
quorum, a snapshot piece, a base pull. Using the peer deadline for the data
path as well sent heartbeats back to the busy runtime under the #3808 load.
A cut data path is rare, so it may be noticed later.

A leader whose broker runtime stalls stops sending appends, and on Linux
the first connection's drivers stall with it without the connection ever
closing. A data path cut while the control port still answers (a firewall
that drops only the first port) stops appends the same way. In both cases
its heartbeats then stall too, and its followers elect a new leader. A
stalled runtime does so at most one peer deadline later than without a
control listener, a cut data path at most one request timeout later.

While control messages go around the first connection, the pool keeps that
connection from being closed as idle. Otherwise a peer that gets only
heartbeats would lose it after the idle timeout, and the next heartbeat
would wait for a redial through the broker runtime.

The handshake names the port the first listener bound. A caller that
dialled a different port went through a proxy or a port mapping, which
would not carry the second port, so it keeps to the first listener. A
mapping that keeps the port number (Docker's `-p 7000:7000`, or a
Kubernetes Service whose `port` equals its `targetPort`) is not detected.
The caller then dials the control port at the address it dialled. If that
port is not forwarded, the dial fails, the peer goes into its reconnect
backoff, and control messages keep to the first listener throughout, so
nothing is lost beyond a failed dial per backoff period.

The listener's admission counts connections from a source separately on
each listener, against the same `FELIX_INTERNAL_MAX_INBOUND_PER_SOURCE`, so a
control connection never takes the place the first connection needs to
redial. The total limit covers both listeners together.

Raft never relied on heartbeats and appends arriving in order: heartbeats
and votes already went on a stream of their own and were answered as they
finished, so a second connection reorders nothing that was ordered. A heartbeat that
arrives before an append sent ahead of it cannot commit that append's
entries early: openraft commits on a follower only up to the log it has
accepted from the current leader (`calculate_local_committed`).
A late heartbeat or vote from an earlier term is refused on its term, as
it would be on any stream. A leader's lease and read rounds count from when
a heartbeat was sent, not when its answer came back, so a slow answer never
stretches a lease.

### Versioning

`version` is this protocol's own, independent of the client protocol's. A peer
speaking a version this broker does not know gets `ProtocolVersion` and the
connection closes; there is no partial understanding.

Additive evolution happens by adding kinds, not by bumping the version. A new
kind on an old peer is an unknown kind, which is already a typed error rather
than a misparse. The version exists for the case additive change cannot cover:
a change to the header or to an existing body layout.

A third case is a change to what brokers *do* with frames they both
understand: a different key-to-shard mapping, a check a follower now makes
before accepting a replicated write. Neither a kind nor a version bump fits,
because both peers parse every frame and still disagree. Such a change is a
fleet feature: each broker reports the ones it implements when it registers
with the control plane, and turns one on only once an operator finalizes it,
which the control plane refuses until every serving broker has reported it. Nothing about it travels on this protocol; see
[Fleet features](control-plane.md#fleet-features).

### Retired numbers

The hybrid engine's replication, fence, election and seal messages are gone,
with the capability bits that offered them. Their numbers stay taken. A peer
built before a kind or bit was retired still reads it the old way, so giving
the number a new meaning would get the new frame misparsed on that peer.
**A retired kind number or capability bit is never used again.**
`felix_wire::internal::retired` lists them, and a test fails if a live kind or
bit takes one. Retiring a number does not change `version`: the header and every
live body are unchanged.

A peer that still sends a retired kind gets the refusal a broker gave it before
the kind was retired, against the frame's correlation id, and the stream reads
on:

| Kinds | Refusal |
| --- | --- |
| 7, 10, 14 to 21, 24 to 26, 29, 31 to 33, 36, 37, 49, 50, 55, 56, 59, 61, 63 (records, bootstraps, rebuilds, fetches, `Fence`, `SealFence`, `SealAck`, `FromCopy`) | `Unavailable`, "replica handler not configured" |
| 41 to 44, 48 (`ElectionFence`, `SetStamped`, `PreVote`, `PreVoteAnswer`, `ElectionKeptFence`) | `UnsupportedKind`, "this broker does not offer the capability this kind needs" |
| 8, 30, 47, 53, 54, 60, 62 (answers: `ReplicateOk`, `FenceOk`, `ReplicateLearnerOk`, `FenceKeptOk`, `FenceAttestedOk`, `SealFenceOk`, `SealAckOk`) | `Malformed`, "`<name>` is not a request" |

Sent before the peer's `Hello`, any of them is refused as every other request
is then, and the connection closes. An `Incarnated` envelope around a retired
kind is refused the way the kind is.

The retired capability bits are 0 (`FENCE`), 1 (`TAIL_FETCH`), 2
(`GENERATION_LABELS`), 4 (`CACHE_FENCE`), 5 (`RECORD_TIMES`), 6 (`BALLOTS`), 8
(`GROUP_FENCE`), 9 (`ELECTION`), 14 (`HEAD_TRIM`), 15 (`LEARNER_ACKS`), 16
(`KEPT_SETS`), 20 (`KEPT_BALLOTS`), 21 (`UNIFIED_FENCE`), 22
(`WRITER_GENERATIONS`) and 24 (`SWITCH_SEAL`). A peer that offers one is not
asked about it.

## Correlation

Every request carries a `correlation_id`, unique per connection and chosen by the
requester. Every response echoes it.

**Every request has exactly one terminal response.** `ForwardPublish` is answered
by exactly one of `ForwardPublishOk`, `ForwardPublishError`, or `NotLeader`;
`ForwardCacheOp` by exactly one of `ForwardCacheOk`, `ForwardCacheError`, or
`NotLeader`; `ConditionalForwardCacheOp` the same way, with
`ConditionalForwardCacheOk` for its success, and `LeaseForwardCacheOp` with
`LeaseForwardCacheOk`. A requester that never receives one, because the connection
dropped, treats the request as failed, so nothing is silently abandoned as
pending.

The two paths share `NotLeader`, which carries a routing answer rather than an
error, and share nothing else. A refusal is answered in the shape of the request
that caused it: a requester matches on the message kind to decide what happened,
so a cache operation refused with a publish's error type would read as a
protocol violation rather than as a refusal.

Correlation ids are per connection, so two connections may reuse a value.
Responses are matched within the connection they arrive on and nowhere else.

Responses on one stream need not come back in request order. A broker answers
`ForwardPublish` and `ForwardCacheOp` as each finishes, up to 256 at once per
stream and `FELIX_INTERNAL_MAX_SERVED_FORWARDS` (4096) across the broker.
A forward past either limit is refused as `Overload` rather than queued, since
queueing would stall the stream. Every other request on a stream is
answered in turn, except Raft messages (see "Raft messages"). Requesters have always matched by correlation
id alone, so this needs no capability bit.

Record batches are not answered in turn because a leader ships many shards at
once over a few streams. Stored one at a time, a batch waited behind every
batch ahead of it on its stream, so the leader's round trip grew with the
number of shards it was shipping while each store stayed fast
([#1968](https://github.com/GetFelix/felix/issues/1968)).

## Flows

### Forwarded publish

```mermaid
sequenceDiagram
    participant A as Broker A (ingress)
    participant B as Broker B (owner)

    A->>A: resolve shard -> Remote(B, generation)
    A->>B: AuthorizedForwardPublish(correlation, shard, generation, payloads, credential)
    B->>B: check own ownership at that generation
    B->>B: verify the credential allows stream.publish here
    alt B owns the shard at that generation and the client may publish
        B->>B: append and commit locally
        B-->>A: ForwardPublishOk(correlation, first_offset, last_offset)
    else B has moved on
        B-->>A: NotLeader(correlation, owner, its generation)
    else the credential is missing or does not allow it
        B-->>A: ForwardPublishError(correlation, Unauthorized)
    else B cannot serve
        B-->>A: ForwardPublishError(correlation, code)
    end
```

The `generation` field is what makes this safe. A forwarding broker names the
assignment generation it resolved against; the owner compares it with its own.

- **Equal**: both agree, and the publish proceeds.
- **Requester behind**: the shard moved. `NotLeader` carries the new owner, so
  the requester can retry against it rather than guess.
- **Requester ahead**: the *owner* is behind, and answers `StaleRoute`. It must
  not accept the write: it would be writing a shard it may no longer hold.

That asymmetry is the point. A generation mismatch in either direction is an
explicit typed answer, and **never a successful ownership claim**.

A forward can also name the incarnation of the stream its route was for. The
owner checks that first, because generations of two incarnations say nothing
about each other: a stream deleted and created again can start at the
generation the deleted one had, for example after a control-plane restore
rewinds the change sequence. On a Raft shard the generation is a term, which
starts over with each group, so the incarnation is the only check there. Any
other incarnation than the one the owner serves is answered `StaleRoute`. See
[Naming the stream incarnation](#naming-the-stream-incarnation).

### Authorization across a forward

Ownership says the owner *may* write the shard. It says nothing about whether
the client behind the forward may, and the owner cannot tell an honest
forwarder from anything else that can reach its port. So a forward carries the
client's own bearer token, and the owner verifies it exactly as a direct
request is verified: against the tenant's keys, for `stream.publish` on that
stream (or `cache.read` / `cache.write` for a cache operation). A credential
that is missing, does not verify, or does not allow the action is refused
`Unauthorized` before anything is written. The owner's decision therefore
depends on the client's authority, not on the forwarder's honesty, which is
the property peer authentication alone cannot give.

The owner does not check that the forwarding broker is registered, or in any
set the control plane names. Every forwarder is a possible sender, since a
client may reach any broker, and the owner's list of brokers comes from its
feed of the control plane, which learns of a new broker after that broker has
started forwarding. A check against it would refuse real brokers. Nothing in a
forward is taken on the forwarder's word: the write, the publisher it records
and any lease token it mints come from the credential the owner verified.
The threat model, abuse case 1, says what this leaves open.

The credential rides two kinds of its own, `AuthorizedForwardPublish` (22) and
`AuthorizedForwardCacheOp` (23): the legacy layouts are frozen, so the field is
appended on a new kind rather than added to the old one. A forwarder holding a
credential always sends the authorized kind (the credential decides the kind,
not a flag), and the legacy kinds, though still decodable, are refused by an
owner on this build for the same reason a missing credential is. An owner from
*before* these kinds answers them `UnsupportedKind`; the forwarder then sends
the legacy kind once, which is all that owner can read and which it checks no
differently, so a rolling upgrade keeps forwarding in that direction. See
[upgrades](../docs-site/src/content/docs/deployment/upgrades.md) for the
other direction.

A forward whose records carry key-and-headers blocks travels as
`HeaderedForwardPublish` (51): the authorized body, then the blocks, a
`u32` count of records and per record a presence byte (`0` or `1`) and, when
it is `1`, `len u32` and the block. A section with no block in it, or a count
that is not the batch's, is malformed. It goes only to an owner that offered
`RECORD_HEADERS`; the pool refuses to send it to any other, and the ingress
broker answers the client that headers cannot be forwarded to that owner. A
forward is never sent without blocks it was given, and the legacy fallback
above never applies to it.

### Client certificates across a forward

With `FELIX_TLS_CLIENT_CERT_BIND_SUBJECT=true` a broker accepts a token only
from a client whose certificate was issued to the token's subject (or its
actor). The broker a client is connected to checks that at login, but the
owner of a forwarded request cannot trust that it did, for the same reason
it verifies the token itself. So the forward carries the client's certificate
chain and the owner checks the binding with its own configuration.

The chain travels in **`ClientCertified`** (kind 66), an envelope around the
forward:

| Field | Encoding |
|---|---|
| correlation id | u64, the inner request's |
| certificate count | u8, 1 to 8 |
| each certificate | u32 length, then the DER bytes, leaf first; none empty, at most 64 KiB together |
| inner kind | u16 |
| inner body | the forward's own body, to the end of the frame |

The inner request is a credentialed forward: `AuthorizedForwardPublish`,
`HeaderedForwardPublish`, any sequenced publish kind,
`AuthorizedForwardCacheOp`, `ConditionalForwardCacheOp` or
`LeaseForwardCacheOp`, or `Incarnated` around one of them. It is always
outermost: an owner refuses a nested `ClientCertified`, a forward with no credential, a correlation id that differs from
the inner request's, and any length over its bound. The envelope's bytes count
toward the frame limit.

A broker offers `CLIENT_CERTS` only when it binds subjects
(`FELIX_TLS_CLIENT_CERT_BIND_SUBJECT=true`), since only then does it check a
chain. The forwarding broker sends the envelope when the client presented a
certificate to it and the owner offered `CLIENT_CERTS`, whether or not the
forwarding broker binds subjects itself. Otherwise the forward is sent exactly
as before, so a cluster that does not bind exchanges the same frames it always
did, client CA or not.

An owner that binds subjects verifies the chain against its own
`FELIX_TLS_CLIENT_CA`, at its own clock, with the same verifier its client
listeners use in a handshake, and then checks that the leaf is issued to the
token's subject or actor, as it would for a client connected to it. A chain
the client CA did not issue, an expired one, one issued to another principal,
or a forward with no envelope at all is refused `Unauthorized` before anything
is written. A forward with no envelope is refused even though some clients
log in without a certificate, such as an MQTT client over plain TCP
(`FELIX_MQTT_TLS=false`): "this client had no certificate" is exactly what a
compromised broker would say, and the owner cannot tell it from the truth. So
with binding on, a client without a certificate is served only on shards its
own broker owns, and its forwarded publishes and cache operations are refused.
An owner that does not bind ignores the chain.

During a rolling upgrade, a forward from a broker that predates the envelope
reaches an upgraded binding owner without a chain and is refused. Upgrade every
broker of a cluster that binds subjects before relying on forwarding.

### A forward that names its producer

`SequencedForwardPublish` (52) is `HeaderedForwardPublish` followed by two
`u64`s: a producer id and the batch's sequence for that producer on the shard.
The owner applies it the way it applies an idempotent Kafka batch: if its log
already holds that sequence for that producer, it writes nothing and answers
with the held batch's offsets, after the same quorum wait a new batch gets. A
held sequence with different payloads is refused `StorageFailed` and nothing is
written.

A sequenced batch whose records carry no key-and-headers block has no
encoding as kind 52, whose section must hold one. It travels as
`PlainSequencedForwardPublish` (64) instead: the `AuthorizedForwardPublish`
body followed by the same two `u64`s, with no block section, and it decodes
with no headers. That is the form a Raft shard's owner can take, since it
refuses a forward with headers until the fleet finalizes
`raft_record_headers`. It goes only to an
owner that offered `PLAIN_SEQUENCED_FORWARDS` and `SEQUENCED_FORWARDS`. A
batch with a block still travels as kind 52, byte for byte as before. The
MQTT listener, today's only sender of a sequenced forward, always attaches a
block.

`RecordSequencedForwardPublish` (65) says the records are independent: each
is a one-record batch at the next sequence, from the one named. Its body is
the `AuthorizedForwardPublish` body, a `u8` that is 1 when each record's
key-and-headers block follows (the same section kind 52 carries) and 0 when
none does, then the producer id and the first record's sequence. Kinds 52
and 64 keep meaning one batch at one sequence, which is how a re-send of a
batch a leader change cut partway must travel, since the owner finishes that
batch as a whole. A Raft leader proposes the records of kind 65 together, in
one proposal of one-record batches, and answers with the first's first offset
and the last's last once all commit. Each record is checked against the log
under its own sequence first, so a re-send is answered from the log for the
records it holds, and a held record whose payload differs is refused as a
reused sequence. Only the records after the held ones are proposed, so the
log never holds a gap in a connection's records. A leader change can cut the
proposal between two records; the sender is told `LeadershipLost` and sends
each record again on its own, answered from the log. An
owner whose shard is not on Raft refuses kind 65 with `UnsupportedKind`
before writing, and the sender falls back to one forward per record. Kind 65
goes only to an owner that offered `RECORD_SEQUENCED_FORWARDS`, which only
the MQTT listener on a member of a Raft group sends.

This is what lets the ingress broker send a batch again after its answer was
lost (see "Retrying a forwarded publish"). The sequences live in the log and
are replicated with it, so whichever member leads next answers a re-send
exactly as the old leader would have. Kind 52 goes only to an owner that offered
`SEQUENCED_FORWARDS` and `RECORD_HEADERS`; kind 64 needs `SEQUENCED_FORWARDS`
and `PLAIN_SEQUENCED_FORWARDS`, not `RECORD_HEADERS`. To any other the pool refuses to
send it, and the MQTT listener refuses the message as `not_owner`, which is
what it did before this kind existed.

An authorized frame relabelled as the legacy kind has trailing bytes and is
refused; a legacy frame relabelled as authorized has no credential to read and
is refused. A peer cannot pick the weaker check by rewriting the kind.

**The `shard` a forward names must be the shard the route was resolved for.**
The owner appends to the shard the message names, so the routing decision and
the batch have to agree: a record whose key resolved to shard 3, forwarded with
shard 0, is written to the wrong log. Nothing downstream detects it, because the owner
legitimately owns shard 0 and the write succeeds, so a whole multi-shard
stream's keys can silently collapse onto one shard while the router dispatched
them correctly all along.

### Forwarded cache operation

A cache key hashes to a shard, and that shard has one owner. A broker that
receives an operation for a key it does not own hands it over rather than
serving it, which is what stops two brokers holding different values for one
key.

```mermaid
sequenceDiagram
    participant A as Broker A (ingress)
    participant B as Broker B (owner)

    A->>A: hash the key -> shard -> Remote(B, generation)
    A->>B: AuthorizedForwardCacheOp(correlation, shard, generation, op, key, value, ttl, credential)
    B->>B: check own ownership at that generation
    B->>B: verify the credential allows the op (cache.read or cache.write)
    alt B owns the shard at that generation and the client may
        B->>B: apply to its cache log
        B-->>A: ForwardCacheOk(correlation, value?)
    else B has moved on
        B-->>A: NotLeader(correlation, owner, its generation)
    else the credential is missing or does not allow it
        B-->>A: ForwardCacheError(correlation, Unauthorized)
    else B cannot serve
        B-->>A: ForwardCacheError(correlation, code)
    end
```

The same generation rules as a forwarded publish, and the same reason: a
mismatch in either direction is a typed answer, never a successful ownership
claim. The same credential check applies too (`Get` and `CounterGet` need
`cache.read`, everything else `cache.write`), for the reason given under
[Authorization across a forward](#authorization-across-a-forward).

`ForwardCacheOk` carries the value a `Get` found or a `Delete` removed, and
nothing for a `Put`. The value is length-prefixed **behind a presence byte**, so
a stored empty value stays distinguishable from a miss. The two mean different
things, and one encoding for both would make a cached empty value read as
absent forever.

Only a read (`Get`, a versioned `Get`, `CounterGet`) is safe to re-send after
an indeterminate answer. A write is not: a `Put` with a TTL restarts its clock,
a counter add counts twice, a conditional write is refused by the version it
wrote, and a `Delete` answers that nothing was removed, or removes a value
written in between. So for a write, a lost answer, and any answer other than
`ForwardCacheOk`, `NotLeader`, `ForwardCacheError` or an `UnsupportedKind`
refusal, is reported as indeterminate rather than retried, and the caller
decides.

An owner answers a retryable code (`Unavailable`, `StaleRoute`, `Overload`)
only when the write was refused before anything was written. On a Raft shard
that means before the group's log took the entry: not leading the term, or
refused by the engine before the append because the leader's lease had lapsed.
Two other refusals before the append are definite and not retried: the shard
full (`CacheFull`) and a record too large for the group's appends
(`TooLarge`). A write the log took and did not see commit (leadership lost,
the commit wait timed out, the group or member stopped, an answer the state
machine did not expect) may still commit, and is answered `LeadershipLost` or
`StorageFailed`, which the requester reports to its client as unknown.

A conditional put or delete, or a get that wants the value's version, travels
as `ConditionalForwardCacheOp` (34): the `AuthorizedForwardCacheOp` body with
a credential that may be empty (a zero length), then a condition byte:

```text
u8  condition   0 none (a versioned Get), 1 absent, 2 version
u64 version     only after a 2
```

The owner checks the condition and writes in one step, and answers with
`ConditionalForwardCacheOk` (35): the correlation id, a `u8` applied flag, a
`u8` presence byte and `u64` version, then the `ForwardCacheOk` value. A
separate kind, because an owner that predates it must refuse the request
rather than read it as an unconditional `Put`. On that `UnsupportedKind` the
forwarder refuses a conditional write, and sends a versioned `Get` again as a
plain one, which answers without a version. A conditional write is not
re-sent after an indeterminate answer either: one that applied would be
refused by the version it wrote.

A conditional put that asks the owner to mint a lease token travels as
`LeaseForwardCacheOp` (45), with exactly the `ConditionalForwardCacheOp` body;
the condition is always absent or a version. The owner verifies the credential
itself, checks that it may have a lease token for the key, and refuses with
`ForwardCacheError` before writing when it may not. It answers with
`LeaseForwardCacheOk` (46): the correlation id, a `u8` applied flag, a `u8`
presence byte and `u64` version, then a `u8` lease tag and what it carries:

```text
u8  lease       0 none (the write did not apply), 1 minted, 2 refused
u32+bytes token       only after a 1, bounded like a credential
u64 expires_at  only after a 1, seconds since the epoch
u32+bytes detail      only after a 2, why an applied write got no token
```

A separate kind, because an owner that predates lease tokens must refuse the
request rather than write without minting. On that `UnsupportedKind` the
forwarder refuses the write, and it treats a plain `ConditionalForwardCacheOk`
answer to this kind as a protocol error. See
[auth.md](auth.md#lease-tokens).

### Handshake

```mermaid
sequenceDiagram
    participant A as Broker A (caller)
    participant B as Broker B

    A->>B: Hello(correlation, node_id = A)
    alt B speaks this version
        B-->>A: HelloOk(correlation, node_id = B)
        Note over A: check the id matches the peer dialled
    else version B does not know
        B--xA: connection closed
    end
```

With capabilities, the same exchange opens with the kind that carries them:

```mermaid
sequenceDiagram
    participant A as Broker A (caller)
    participant B as Broker B

    A->>B: HelloCapable(correlation, node_id = A, bits)
    alt B offers the baseline
        B-->>A: HelloCapableOk(correlation, node_id = B, bits)
    else B predates 0.8
        B-->>A: UnsupportedKind(correlation), or bits without the baseline
        Note over A: closes the connection
    end
```

### Subscribe

A subscription for a shard this broker does not own is **redirected**, not
proxied. See [subscribe routing](subscribe-routing.md) for the decision and the
measurements behind it.

The primitive is `NotLeader`, which carries the owning node's id, its advertised
address, and its generation. It is the answer to a misrouted subscribe, and it
is also what ends a live subscription whose shard has moved.

No relay kinds are defined, because nothing relays. Should proxying ever be
added they are additive: an unknown kind is already a typed error rather than a
misparse, so it needs no version bump.

### Naming the stream incarnation

A forwarded publish or cache op travels inside an `Incarnated` frame (kind 40)
to name a stream or cache incarnation:

| Field | Type |
| --- | --- |
| `correlation_id` | `u64`, the inner request's |
| `incarnation` | `u64` |
| `kind` | `u16`, the inner request's kind |
| body | the inner request's body, unchanged |

A frame without an incarnation is the inner kind byte for byte. One envelope
only, around a forward whose correlation id matches; anything else is
malformed.

A forwarded publish or cache op names the incarnation its route was for, in the
same envelope, when that is not 0. On a Raft shard this is the incarnation of
the group the ingress broker's own member belongs to, or of the placement when
it holds no member. On an in-memory shard it is the assignment's. Every owner it
reaches offered `FORWARD_INCARNATION`, which is in the baseline. For a stream or
cache from before incarnations, the forward is its own kind byte for byte and is
checked by generation alone, or on Raft not at all.

The incarnation is read once, when the request is routed, and stays with it
through every retry and `NotLeader` redirect of that forward. If the ingress
broker's routes change in between, the forward still names the old one and is
refused. The MQTT listener is the one sender that routes a message again for
each send. It compares each new route with the incarnation the message was
resolved to, and sends nothing while the two differ.

The owner compares the named incarnation before the generation, for reads as
well as writes:

- **Raft shard**: with the group the request is then served by. The owner looks
  that group up once, checks its incarnation, and proposes to it or reads from
  it. A group that closed in the meantime refuses, so a stream or cache created
  again after the check is not reached.
- **In-memory shard**: with the incarnation its routes give the shard, and again
  with the memory group's once the write holds the group's order. A group cannot
  be replaced while a write holds it, and nothing has been fanned out yet.

A publish is also compared with the stream registered on the owner, whose catalog
can be ahead of its routes and its groups. The batch is fanned out through the
handle that was compared, so a stream registered later is not reached.

Any mismatch is answered `StaleRoute` and nothing is written: the ingress
broker's routes are for a stream that was deleted, or the owner's are. The
ingress broker tries again within its attempt limit. If the refusals go on, it
answers the client `shard_unavailable` with the reason `stale`, which a client
retries. An MQTT publish is held for the rest of the forward budget and then
refused as `not_owner`, or reported as unknown if an earlier send of it lost its
answer.

A forward that names no incarnation is served as before the check. Recreating a
name deleted before incarnations were finalized is refused by the control plane,
so an incarnation-0 route for a name that now has an incarnation does not arise.

During a rolling upgrade, v0.8.0-preview.4 and older 0.8 previews read the
envelope and ignore the incarnation on a Raft shard, and they name none when
they route to one. A forward to or from such a broker is therefore unchecked, as
it was before the upgrade, and nothing is refused because of the mix. The check
holds between two brokers once both run 0.8.0. An owner that makes it on Raft
shards offers `RAFT_FORWARD_INCARNATION`.

### Pinging a leader

A follower asks each broker that leads a shard it follows whether it is there:
`Ping` (kind 38), answered with `Pong` (kind 39). Both bodies are the
correlation id alone. It goes on the connection's control lane, so it never
waits behind a forwarded publish. It is answered as soon as it arrives, so it
never waits behind a slow fence either (see "The transport"). The answer comes
from the broker's serving runtime rather than the transport task, so a broker
whose runtime is stuck reads as unreachable. Sent only to a peer that offered
`PING`; one that did not is not watched at all, so a rolling upgrade never
reads as a dead leader.

### Raft messages

A broker that runs per-shard Raft groups (`docs/per-shard-raft.md`) sends its
members' messages to the other members' brokers as `Raft` (kind 57), answered
with `RaftAnswer` (kind 58). Both go only between peers that offered `RAFT`.
A sender whose peer did not offer it sends nothing and tells Raft the member
was unreachable, so a rolling upgrade looks like a peer that is down, and
Raft tries again later.

Each body is the correlation id, then a Raft body laid out by the
replication crate (`crates/server/felix-replication/src/raft/wire.rs`). The
frame layer reads only the correlation id. The Raft body is Felix's own
layout, written field by field, not openraft's serde output, so upgrading
openraft cannot change the bytes. Integers are big-endian. A name is a `u16`
length and UTF-8 bytes, at most 512. An optional value is a `u8` (0 absent,
1 present) followed by the value.

| Field | Layout |
| --- | --- |
| layout | `u8`, 7 (layout 1 had no report byte, layout 2 no snapshot data, layout 3 no target version in a membership, layout 4 no piece entry, layout 5 no send number, layout 6 no re-form epoch). A reader refuses any other with an error that names the layout, so two builds on different layouts refuse each other's messages instead of misreading them. A sender checks the layouts the peer stated in its handshake first and sends nothing when they share none (see "Raft layouts" under "Capabilities") |
| message | `u8`: 1 append with no entries (a heartbeat), 2 append with entries, 3 vote, 4 pre-vote, 5 snapshot, 6 leader transfer, 7 written position, 8 read index, 9 heartbeats together (see below; its header differs after the deadline), 10 watched, 11 base pull, 12 read point |
| deadline | `u32`: how long the sender waits for the answer, in milliseconds |
| group | tenant, namespace, stream (names), shard `u32`, kind `u8` (0 stream, 1 cache), epoch `u64` |
| re-form epoch | `u64`: the group epoch the sending copy runs in, its `raft-epoch`, 0 without one. A member refuses as unreachable a message whose re-form epoch is not its own copy's, so a copy a re-form left behind cannot vote in, append to or lead the new group (`docs/per-shard-raft.md`, "A copy the record has left is closed") |
| member | broker (name), copy id `u64` |
| beat | `u64`: on a leader's append, how long it may now stay silent, in milliseconds; 0 otherwise |
| send number | `u64`: on a leader's append, its place among the leader's appends in that term. A follower stores the beat only from an append numbered above the last one it stored a beat from. 0 otherwise |
| report | `u8`: 1 on a leader's append with entries when it wants the member's written position back (message 7); 0 otherwise. 2, which older builds send, reads as 1. Any other value is refused |
| vote | term `u64`, the member voted for, committed `u8` |
| log id | term `u64`, index `u64` |

After the report byte comes the message:

- **Append**: the leader's vote, the previous log id (optional), the
  leader's commit (optional), and for message 2 a `u32` count and that many
  entries. An entry is its log id and a payload: `u8` 0 for a blank entry,
  1 for a record (append time `u64`, `u32` length, the bytes), 2 for a
  membership, 3 for the one record of an idempotent batch (producer id
  `u64` and sequence `u64`, then the record), 5 for a conditional
  publish's record (the offset it must be written at, `u64`, then the
  record). A member writes entry 5 as the record only when the entry's
  index is that offset, and as a blank entry otherwise. A leader replicates
  entries read back from its log, which hold only that outcome, so it sends
  entry 5 to no one today. Adding it left the layout at 5, so every other
  frame is byte-identical to a build without it, and such a build refuses
  a conditional entry by its tag (`5 is not an entry payload`) rather
  than store the record unconditionally. 6 is a head trim (the floor
  `u64`, then the record: append time, length and the trim's headers).
  Unlike 5 it is sent, since the log holds the trim mark, and a build
  without it refuses the whole append (`6 is not an entry payload`), so a
  leader writes one only once the fleet has finalized `raft_head_trim`. A
  trim with an expected offset or a producer is refused to encode. 7 is a
  record with its publisher id, its key-and-headers block, or both: a flags
  byte (1 publisher, 2 headers; any other value is refused), each present
  one as a `u32` length and its bytes, publisher first, then the record
  under its own tag (1, 3 or 5). A record with neither is never wrapped,
  so its frame is unchanged. A build without 7 refuses the whole append
  (`7 is not an entry payload`), so a leader writes one only once the fleet
  has finalized `raft_record_headers`. A trim with either is refused to
  encode. 8 is an atomic commit, laid out as 1 with the encoded commit
  record as its record, and may sit inside 7 for its publisher. A build
  without 8 refuses the whole append (`8 is not an entry payload`, or
  inside 7 `8 is not a record a publisher names`), so a
  leader writes one only once the fleet has finalized `raft_atomic_commit`.
  A commit with an expected offset or a producer is refused to encode.
  9 is a consumer group's write, laid out as 1 with the encoded group entry
  as its record (`docs/per-shard-raft.md`, "Consumer groups"). It never sits
  inside 7, and one with an expected offset, a producer, a publisher or
  headers is refused to encode. A build without 9 refuses the whole append
  (`9 is not an entry payload`), so a leader writes one only once the fleet
  has finalized `raft_consumer_groups`.
  Tags 4 and 10 carried one record of a batch of several (a "piece") in
  builds before batch entries. They are retired and never reused: this
  build refuses an entry tagged with either, at the top level or inside 7,
  with an error naming it a piece entry from a build before batch entries.
- **Vote and pre-vote**: the candidate's vote, its last log id (optional),
  and the vote of the leader that asked for the election (optional), which
  is present only when a leader hands over leadership.
- **Snapshot**: the leader's vote, the last log id the snapshot covers
  (optional), and its membership with that membership's log id (optional).
  Then one piece of the snapshot's data: the whole snapshot's length
  (`u64`), where this piece starts in it (`u64`), and the piece (`u32`
  length, then the bytes). A cache shard's member keeps the pieces in order
  and installs the snapshot at the last. A stream shard's snapshot holds no
  records, only the cut batches a member must refuse and its consumer-group
  table (`docs/per-shard-raft.md`). Installing one would purge records the
  member was never sent, so no member takes one: each answers
  `NoSnapshots`, and a member that is behind is sent entries.
- **Leader transfer**: the leader's vote, the member to take over, and the
  leader's last log id (optional).
- **Written position**: the member that sends it, and the log id of the
  last entry it has written, fsynced or not. A follower sends it to the
  leader whose append asked for it (report 1), once that append's entries
  are written and before their fsync. It is addressed to the leader's
  member. The leader uses it only to acknowledge a `Quorum` write early on
  a stream that does not fsync on commit (`docs/per-shard-raft.md`,
  "Two signals from one append"). It never moves the commit index.
- **Read index**: nothing after the header. A follower asks its leader's
  member for one before it serves a read that could start below a head
  trim's floor, then waits until it has applied the index
  (`docs/per-shard-raft.md`, "Head trims"). Adding it left the layout at
  5. A build without it refuses the message (`8 is not a Raft request`),
  so a follower sends one only once the fleet has finalized
  `raft_follower_read`. Only cache groups' followers still send it; a
  leader answers it for any group, for the stream followers of a build
  that predates the read point.
- **Read point**: nothing after the header. What a stream group's follower
  sends for the same purpose. An entry that holds no record, a head trim
  included, can take no offset, so the answer names the entry as well as
  the offset. Sent only to a peer that offered `RAFT_READ_POINT`.
- **Base pull**: the asking learner's member, the first index wanted
  `u64`, the most bytes `u32` and the most entries `u32`. Sent only to a
  peer that offered `RAFT_BASE_PULL`. The voter reads it from its log
  alone and serves nothing past its base. Like every message it carries
  the sender's re-form epoch, so a copy a re-form left behind can neither
  pull a base from the new group nor serve one to it.

A membership is a `u8` count of voter sets (two during a joint change), each
a `u8` count and that many members, then the members that are not voters the
same way, then the version of the target the membership was made from: the
incarnation and the counter, a `u64` each. At most 64 members in a set.

The answer has the same first byte, then:

| Message | Then |
| --- | --- |
| 1 appended | `u8` 0 and the last log id accepted (optional); 1 a conflict at a log id, then an optional hint (a `u32` count and that many log ids); 2 a higher vote |
| 2 voted | the voter's vote, granted `u8`, its last log id (optional) |
| 3 snapshot | the member's vote |
| 4 transferred | `u8` 0 accepted; 1 the vote changed (expected and actual votes); 2 the log is not flushed yet (expected and actual last log ids, optional) |
| 5 written position taken | nothing |
| 6 read index | an offset (optional `u64`): the end of the last entry the follower must apply before it reads. Absent when the member cannot give one: it does not lead, or a majority did not confirm in time that it still does |
| 9 base | the lowest index the voter serves `u64` (the higher of its log's first entry and the trim floor at the base), then a `u32` count (at most 4,096) and that many entries. The entries run in order from the asked index and stop at the base's last entry, at the asked count, or past the asked bytes (8 MiB at most), but always carry the first. Empty when that index is above the asked one, and the learner starts again there. The first entry starts at its index under the older offset rule |
| 10 base at | as 9 base, with the first entry's offset `u64` and offset rule `u8` (1 after the offset-rule marker, else 0) between the lowest index and the count. Sent instead of 9 only when the first entry does not start at its index under the older rule, which only a fleet that finalized `raft_snapshot_offsets` writes. The learner stages the base at that offset and refuses a voter whose next chunk starts anywhere but where its staged log ends |
| 11 read point | the last entry the follower must apply before it reads (optional): its index `u64`, then the offset it ends at `u64`. Absent when 6 would be |
| 16 unreachable | a reason (name layout, up to 1,024 bytes) |
| 17 no such member | the group and member. The broker holds no member for that copy and epoch |
| 18 stopped | the group and member, and a reason |
| 19 no snapshots | the group and member |
| 21 slow | the group and member. Only inside a heartbeats answer: the member had not answered by the time the others had. Its broker is up |

#### Heartbeats together

To a peer that offered `RAFT_BEATS`, a broker sends the heartbeats it hands
off for members on that peer within a short window (1 ms by default) as one
`Raft` body:

| Field | Layout |
| --- | --- |
| layout | `u8`, 7 |
| message | `u8` 9 |
| deadline | `u32`: the longest of the heartbeats' deadlines, in milliseconds, where a listener reads every body's |
| wait | `u32`: how long, in microseconds, the listener waits for the rest once the first has answered |
| count | `u16`, 1 to 512 |
| heartbeats | `count` times: a `u32` length, then a whole message 1 body as above |

Anything but a message 1 body inside refuses the whole body. The answer is
the layout byte, `u8` 7, a `u16` count equal to the request's, then each
heartbeat's whole answer body behind a `u32` length, in the request's order.
A sender refuses an answer with any other count. A listener that cannot read
the body answers once, with an ordinary unreachable answer, which the sender
takes as every heartbeat's.

The listener hands every heartbeat to its member at once. Until the first
answers, all wait: the broker is slow, not one member. After that, a member
still silent `wait` after the first answer is answered 21 slow, so one stuck
member holds the rest up by no more than `wait`. Nor does that wait run past
`deadline`, counted from when the body arrived, less one `wait` for the
answer's trip back, so a late first answer does not time out the whole batch.
A broker sends a quarter of its heartbeat interval, never less than its window. A single heartbeat, and
every heartbeat to a peer without the capability, goes as message 1.

A body that does not read is answered as unreachable. A count larger than the
bytes left can hold is refused before anything is sized from it, and so are
trailing bytes. Records in an append stay slices of the received frame. A
membership entry with no voters is refused.

An append carries what crosses a 1 Gbit/s link in a quarter of its deadline:
about 6 MB at the 200 ms heartbeat, never more than 32 MiB, and at least one
record whatever its size. The rest of the deadline is for the follower's
fsync and the answer. The sender cuts a longer append, and openraft takes the
answer as a partial acknowledgement and sends the rest next. An append that
could not arrive in time would be cut the same way on every retry, so a
follower far behind would never catch up.

The first record is sent however large, so its size also sets the deadline.
An append whose first record is past the budget gets as long as that record
needs at the same rate, up to the 10 s a follower allows: about 1.1 s for the
largest record. The follower is told the same deadline. Without this, a record
that takes longer than the heartbeat to cross the link would time out on every
retry, and every entry after it would wait behind it for good.

On a Raft shard a record over 32 MiB (payload, key and headers, and
publisher) is refused before it is proposed, with nothing written. That is
the most one append carries, and it keeps every entry well inside a frame
and its deadline near a second. Cache writes take the same bound on key and
value. A client
publishing to the shard's leader is told the request is invalid and not to
retry, and so is one whose publish was forwarded there (`TooLarge` below). The
MQTT listener refuses such a record when it comes in, with `PUBACK` 0x83 and
reason string `record_too_large`, so the messages batched with it are still
written. It allows for the longest publisher a leader can store with the
record, so its limit is 265 bytes lower and the same on every broker. The
defaults (16 MiB client frames, 1 MiB MQTT packets) stay under the bound.

Two smaller limits apply first, when the leader builds the append: at most
1,024 entries (`RuntimeConfig::append_entries`) and at most 4 MiB of records
read from the log (the log reader's page). At 1 KiB records that is about
1 MiB per append, and never more than 4 MiB. The wire budget (256 KiB
to 32 MiB) still cuts an append that does not fit. So the cut above only
shortens an append whose deadline is under about 130 ms, or one record
larger than the budget's rest.
openraft's default of 300 entries would cap an append of
1 KiB records at about 300 KB, and a follower behind would take over ten
times the round trips to catch up.

Raft calls have in-flight budgets per peer of their own
(`FELIX_INTERNAL_MAX_INFLIGHT` each), so groups waiting on a slow peer cannot
take the permits its pings and fences need. Appends that carry entries have
one budget and every other Raft message another, so appends stalled on a slow
follower cannot shed other groups' heartbeats and votes.
A Raft message shed at a budget is not `Unreachable`: the peer was never dialled,
so the shed neither counts it down nor marks it healthy, and the message is sent
again later. Its requests already in flight still answer or time out.

An append with entries goes on the replication streams. Every other Raft
message goes on the control stream, so a heartbeat or a vote never waits
behind records. The pool picks the stream from the message byte. A listener
answers each `Raft` as it finishes, matched by correlation id, like the
control requests: an append waits for an fsync that a vote behind it should
not. At most 1,024 Raft messages run per stream; past that one is refused
with `ReplicateError` `Overload`, and the sender treats it as unreachable.
The listener reads the deadline from bytes 2 to 6 without decoding the rest,
and gives up on a message at that deadline, or at 10 s if it names longer,
answering `ReplicateError` `Unavailable`. The sender has given up by then, so a
member stuck on storage cannot hold the stream's permits.


## Errors

Typed, because they need different responses:

| Code | Meaning | What the requester does |
| --- | --- | --- |
| `NotLeader` | the shard is owned elsewhere | retry against the named owner |
| version mismatch | the peer speaks a version this broker does not know | the connection closes; there is no frame to answer with, because a reply would carry the version the peer just rejected |
| `StaleRoute` | the *responder* is behind the requester's generation, or the two name different incarnations of the stream or cache | retry shortly; the owner, or the requester's routes, are catching up |
| `Unavailable` | the owner cannot serve right now, e.g. still opening | retry with backoff |
| `Unauthorized` | the peer is not permitted, or the credential a forward carries is missing or does not allow the write | do not retry |
| `Overload` | the owner is shedding load | retry with backoff |
| `ProtocolVersion` | version not understood | do not retry; close |
| `Malformed` | the body did not decode | do not retry; close |
| `StorageFailed` | the responder tried and its own disk failed, or a write it handed to a Raft group's log did not commit in time | do not retry; nothing is wrong with the request, and the write may have landed: report a write indeterminate |
| `LogGap` | a replication batch starts past the follower's tail, or past its uncompared older-generation records. Only the retired replication kinds carried it, so no current broker sends it | resume from `expected_offset` |
| `LogConflict` | a replication batch disagrees with stored bytes. Only the retired replication kinds carried it, so no current broker sends it | do not retry; the logs have diverged |
| `FencedEpoch` | the sender named an epoch older than the responder's. Only the retired replication kinds carried it, so no current broker sends it | do not retry; it is no longer the leader |
| `StaleSet` | the responder counts a newer replica set than the sender named. Only the retired election kinds carried it, so no current broker sends it | do not retry |
| `UnsupportedKind` | the responder predates the kind that was sent | do not retry with that kind; a forwarder falls back to the legacy forward kind once |
| `LeadershipLost` (13) | the owner wrote a `SequencedForwardPublish`, or a cache write on a Raft shard, and stopped leading the shard before a majority held it. Sent only in answer to a sequenced forward (kind 52 or 64) or a forwarded cache op | the batch may be in the log: report it indeterminate; the MQTT listener sends it again under the same sequence to whoever leads now |
| `TooLarge` (15) | the owner refused a forwarded publish or cache write whose record is larger than its Raft group's appends carry; nothing was written. A forwarder also uses it for a request too large for one internal frame, which it never sends | answer the client `invalid_request` with `fatal`, as a direct write of the same record is answered; do not resend. A requester that predates the code cannot decode the frame and reports the write indeterminate, as for `CacheFull` |
| `CacheFull` (14) | the owner refused a forwarded cache put or counter add because the shard's Raft group is at its state bound; nothing was written. Sent only in answer to a forwarded cache op on a Raft shard | answer the client `limit_exceeded` with `detail.reason` = `cache_full`; do not resend until deletes or expiries of values free room (counters are never freed, [#3243](https://github.com/GetFelix/felix/issues/3243)). A requester that predates the code cannot decode the frame: its reader ends that one lane (`peer/pool/connection.rs`, `open_stream`), the waiter gets no answer and times out after the forward timeout, and a put or add, which is not idempotent, is reported to its client as indeterminate without a retry (`serving/forward.rs`, `forward_cache`). Other requests in flight on that lane time out the same way, and the next one sent to it finds it ended, fails as disconnected and replaces it. Nothing was written |
| `StorageQuota` (16) | the owner refused a forwarded publish, cache put or counter add because the tenant's or the namespace's stored bytes are at their limit; nothing was written. Sent only once the fleet has finalized `storage_refusals`; before that the owner answers `Unavailable` | answer the client `limit_exceeded` with `retry_after` and `detail.reason` = `storage_quota`, for a namespace's limit too, since the code does not say which; do not resend. No broker sets a storage limit yet |
| `DiskLow` (17) | the owner refused the same because its own disk is below its reserve; nothing was written. Gated the same way | answer the client `overloaded` with `retry_after` and `detail.reason` = `disk_low`; do not resend |

### Refusal reasons

A replica's `ReplicateError` names why it refused in `detail`, as text.
To a caller that offered `REFUSAL_REASONS` it also sends the reason as
fields after the detail, and the leader reads those instead of the text:

```text
u8 tag    1 PromisedTo: u64 generation, u32+bytes leader
          2 Accepted:   u64 accepted, u64 sender
          3 View:       u64 have, u64 sender
          4 Assigned:   u64 assigned, u64 sender
          5 NotAReplica
          6 NotVoter
```

`sender` is the generation the refused request named, so a reason is read
only for the request it answers. A tag the reader does not know fails the
decode rather than reading as no reason. Any other caller gets the original
body, byte for byte, and reads the detail as it always has; a leader falls
back to the detail whenever the fields are absent.

The live kinds are `ForwardPublish` 1, `ForwardPublishOk` 2,
`ForwardPublishError` 3, `NotLeader` 4, `Hello` 5, `HelloOk` 6,
`ReplicateError` 9, `ForwardCacheOp` 11, `ForwardCacheOk` 12,
`ForwardCacheError` 13, `AuthorizedForwardPublish` 22,
`AuthorizedForwardCacheOp` 23, `HelloCapable` 27, `HelloCapableOk` 28,
`ConditionalForwardCacheOp` 34, `ConditionalForwardCacheOk` 35, `Ping` 38,
`Pong` 39, `Incarnated` 40, `LeaseForwardCacheOp` 45, `LeaseForwardCacheOk`
46, `HeaderedForwardPublish` 51, `SequencedForwardPublish` 52, `Raft` 57,
`RaftAnswer` 58, `PlainSequencedForwardPublish` 64,
`RecordSequencedForwardPublish` 65 and `ClientCertified` 66. Every other
number up to 66 is retired (see "Retired numbers"). A peer that predates a
kind rejects it rather than misreading the body, which is why each is a new
kind rather than a field on an older one: this protocol freezes existing body
layouts. `ReplicateError` is now only a listener's answer to a Raft message
it sheds or times out.

`NotLeader` is a distinct kind rather than an error code, because it carries a
routing answer rather than only a reason.

## Acknowledging a forwarded publish

**The ingress broker never acknowledges before the owner has.** A forwarded
publish is acknowledged from the owner's answer and from nothing else.

This overrides `ack_on_commit`, the broker setting that otherwise decides
whether a publish is acknowledged on enqueue or after commit. That setting is a
statement about a *local* write ("accepted into this broker's ingress queue is
good enough"), and for a forward the ingress broker has accepted nothing: the
data is not on its disk, and the owner may still refuse it. So a forward always
takes the commit-ack path, whatever the setting says.

The owner's write is durable-then-answer, so `ForwardPublishOk` means the batch
is as safe on the owner as a local publish would have been on the ingress
broker.

The ingress broker passes the owner's `first_offset` on to a client that asked
for ack offsets. Every owner offers `FORWARD_OFFSETS`, so a stream with no log
is answered with the empty range and relayed without an offset.

## Retrying a forwarded publish

One question decides it: *could the owner already have applied this batch?* If it
could, a retry is a duplicate rather than a repair, and the ingress broker has no
way to tell the two apart.

| Outcome | Applied? | Retried |
| --- | --- | --- |
| Shed, backoff, unreachable | No, nothing was sent | Yes |
| `NotLeader` | No, the refusal is the evidence | Yes, against the owner it names |
| `StaleRoute`, `Unavailable`, `Overload` | No, refused before writing | Yes |
| `Unauthorized`, `Malformed`, `StorageFailed` | Refused, or tried and failed | No |
| Connection dropped, request timed out, this broker shut down while it waited | **Unknown** | **No** |

The last row is the important one. The batch may be on the owner's disk, and no
answer is coming. The publish is reported as *indeterminate* rather than failed,
because "failed" is a claim the ingress broker cannot make.

**This is stricter than `AtLeastOnce` allows**, deliberately. A duplicate
produced inside the broker is invisible to the client, which holds the
`request_id` and is the only layer that could deduplicate. A client that wants
the retry can reissue and know that it did.

The exception is a sequenced forward (`SequencedForwardPublish` or
`PlainSequencedForwardPublish`). Its owner recognises a batch it already holds, so the MQTT listener sends it again after a lost answer, under
the same producer id and sequence, to whichever broker owns the shard by then,
this one included. It keeps trying within the forward budget
(`BrokerConfig::forward_budget`). Once an answer was lost, only a later success
settles the write. A refusal from a later send says nothing about the first, so
the device is told neither. An owner deposed while it waited for the majority answers
a sequenced forward `LeadershipLost`, which the listener treats like a lost
answer. A token the owner could not check, as opposed to one it refused, is
answered `Unavailable` rather than `Unauthorized` on this kind, so the device is
not told its token was rejected.

Retries are bounded by an attempt budget, so a shard being reassigned converges
or fails explicitly instead of chasing `NotLeader` around the cluster. A redirect
back to a `(broker, generation)` the batch has already been sent to is refused
rather than followed: that is a loop, and following it would bounce the batch
between two brokers that disagree.

A redirect to a broker *not* yet tried is followed even when the generation has
not advanced. On a freshly formed cluster every shard sits at its first
generation (0, or for a stream with an incarnation the sequence number of the
change that assigned it), so a requester whose routing snapshot has not
converged points at the wrong owner *there*, and the correct owner's redirect
is at that same generation. Refusing
every same-generation redirect made that transient misroute fatal instead of
self-correcting.

## Chains are refused, not relayed

A broker asked for a shard it does not own answers `NotLeader`. It never forwards
onward on the requester's behalf. One request crossing an unbounded chain of
brokers would have unbounded latency and a failure mode nobody can reason about;
the requester holds the decision instead. This applies to a forwarded cache
operation exactly as it does to a forwarded publish. Both go through the same
ownership check for that reason.

## The transport

Peers reach each other over a QUIC endpoint of their own. What it guarantees,
and what it refuses:

**Peers authenticate each other, when told how.** With `FELIX_INTERNAL_TLS_CERT`,
`FELIX_INTERNAL_TLS_KEY` and `FELIX_INTERNAL_TLS_CA` set (all three or none),
both ends of every peer connection present a certificate and verify the other's
chains to the CA. The certificate's DNS name is the broker's identity, and it
is checked in both directions: a dialler verifies the listener's certificate
against the node id it meant to reach, so a catalog entry pointing at the wrong
broker fails in the handshake; and the listener checks the node id a peer
claims in `Hello` against the certificate it presented, so a broker holding a
valid certificate for one name cannot speak as another. A peer without a
certificate, with one from another CA, with an expired one, or claiming a name
its certificate does not carry, is refused: the first three in the handshake,
the last with `Unauthorized` and a closed connection. So is a peer that sends
any request before its `Hello`. It follows that a node id
has to be a valid DNS name, and startup refuses one that is not.

Rotation is a file swap: the certificate and key are re-read every thirty
seconds and installed for the *next* handshake, and connections already up keep
the identity they were made with, so a rolling renewal (cert-manager's, say)
never drops healthy traffic. The CA bundle is read once; changing trust roots
is a restart. Nothing about the key is ever logged; a load failure names the
variable and the path.

Without the three variables the transport runs **unauthenticated**: the link
is encrypted, brokers present self-signed certificates and accept any, and
anything that can reach the port is a peer. A broker with `FELIX_NODE_ID`
refuses to start in that mode unless `FELIX_INTERNAL_ALLOW_UNAUTHENTICATED=true`
says the operator has put the internal listener on a network only brokers can
reach.

**Connections are pooled and reused.** Repeated requests to one peer share a
connection; several multiplexed streams carry them, because a QUIC stream is
ordered and one large forwarded batch would otherwise hold up every smaller
request behind it. The streams come in three classes, and a request only ever
goes on its own class's streams:

| Class | Streams | Carries |
| --- | --- | --- |
| Control | 1 | `Hello`, `Ping`, and `Raft` that carries no entries |
| Forward | `FELIX_INTERNAL_STREAMS_PER_CONN` | `ForwardPublish`, `ForwardCacheOp` |
| Replication | `FELIX_INTERNAL_STREAMS_PER_CONN` | `Raft` appends with entries |

A forwarded `Quorum` publish is answered only after the owner's Raft group
commits it, and that needs the owner's appends to the other members answered.
When two brokers forward to each other, each one's appends are the other's
forward's quorum, so appends behind forwards on a stream served one request at
a time would deadlock until every quorum timed out
([#1458](https://github.com/GetFelix/felix/issues/1458)). Separate classes
keep them off forward streams on the sending side, and a broker answers
forwards out of order on the serving side. A ping or a vote stuck behind a
forward would read as a dead leader, hence the control stream.

Raft messages on any stream are answered as each finishes, matched by
correlation id, so a slow append never holds up a heartbeat behind it.
`Hello` is answered before the next request is read, because every later
request on the connection is checked against the identity it gives. A ping
touches no state. Forwards are held per shard on the forwarding broker until
answered, so round-robin within a class reorders nothing that depends on
order.

**No stream stays wedged.** A requester replaces a stream after two timeouts
in a row with no answer between them, or as soon as either half of it has
ended, and keeps the connection and every other request on it
(`felix_broker_peer_lanes_replaced_total`). It says so by offering
`LANE_RENEWAL`. To such a requester, a request answered in turn may hold its
stream for at most `FELIX_INTERNAL_REQUEST_TIMEOUT_MS`, the requester's own
timeout: past that nobody is waiting, so the broker drops the stream and lets
the handler finish on its own. A requester that did not offer the bit never
opens another stream, so a dropped one would be lost for the life of the
connection; its streams are kept, and a slow handler's late answer is still
sent. Closing the whole connection instead was rejected: it would fail every
forward in flight on it as indeterminate.

Forwards and the other two classes also have separate in-flight allowances of
`FELIX_INTERNAL_MAX_INFLIGHT` each, so forwards at their limit cannot shed the
replication that would let them finish. A forward's own timeout is
`FELIX_PUBLISH_QUORUM_TIMEOUT_MS` + 1 s (never less than
`FELIX_INTERNAL_REQUEST_TIMEOUT_MS`), so the owner's quorum wait ends first and
its answer arrives rather than an indeterminate timeout.

**Every request terminates.** A connection that drops fails every request
waiting on it at that moment, rather than leaving each to reach its own timeout.
This is what makes the correlation rule above true in practice: a forwarded
publish is never left pending.

**An unhealthy peer cannot consume this broker.** Three bounds, each failing
differently:

| Bound | What crossing it means |
| --- | --- |
| In-flight requests per peer | Requests are shed immediately, not queued. Nothing was sent, so the caller may retry elsewhere at once |
| Reconnect backoff | A peer that refuses connections is redialled on a jittered exponential schedule, and requests arriving inside the window fail without a dial. Jitter matters because every broker notices the same peer restart at the same moment |
| Request timeout | A peer that accepts a request and never answers still releases its waiter |

**A dropped connection and a timeout are not retryable.** The peer may have
applied the write before the answer was lost, so retrying is a duplicate rather
than a repair. Only a shed request, where nothing was sent, is safe to retry
as-is.

Idle connections are closed: rebalancing changes which peers a broker forwards
to, and a connection to one it no longer talks to is a file descriptor and a
keepalive with nothing to do.

## Limits and validation

Every peer-provided field is validated before it is used to allocate:

- Declared payload counts are bounded by what the remaining bytes could hold,
  before any allocation, exactly as the client binary path does.
- String fields are length-prefixed and bounded, and must be valid UTF-8.
- The total body is bounded by the frame length, which is itself bounded.

Peer-provided does not mean trusted. A broker is authenticated, not assumed
correct: a compromised or buggy peer must fail decoding rather than be able to
allocate on demand.
