# Threat model: the broker-internal surface

For [#128](https://github.com/GetFelix/felix/issues/128). Covers the forwarding
and replication paths as they exist today, and says which controls are
**present**, which are **absent**, and which are **absent by design pending a
named issue**.

Every claim here was checked against the code. Where a control does not exist,
that is stated plainly rather than described as future work.

This is the detailed record for one boundary. The whole-system threat model,
covering clients, the control plane, its Raft peers and disks, is
[Threat model](https://docs.getfelix.dev/security/threat-model/) on the docs
site.

## The surface

One listener, separate from the client-facing one
(`crates/server/felix-replication/src/peer/server.rs`), speaking `felix-internal/1` over QUIC.
It accepts these families of request:

| Family | Messages | Effect on the receiver |
|---|---|---|
| Handshake | `Hello` | None; names the caller |
| Forwarded publish | `ForwardPublish` | **Appends to a stream's log** |
| Forwarded cache op | `ForwardCacheOp`, `LeaseForwardCacheOp` | Writes a cache key |
| Raft | `Raft` (vote, append, snapshot, transfer, written, read index, base pull) | **Appends to, or truncates, a group member's log** |
| Hybrid replication | `ReplicateRecords`, `ReplicateBootstrap`, their cache, group, dead-letter and counter variants, `ReplicateRebuild`, `ReplicateFetch`, `Fence`, `PreVote`, `SealFence`, `SealAck`, `FromCopy` | None: refused `Unavailable` from any sender (`StreamEngine::handle`, `services/felix-broker-service/src/shards/engine.rs`) |

## Trust boundary

**mTLS is optional, and without it the network is the boundary.** This is the
single most important fact in this document and everything below follows from it.

The listener applies three defences, and `server.rs` is explicit that none of
them is authentication:

1. **A separate port**, with startup refusing a configuration where the peer and
   client listeners share one.
2. **ALPN.** Both ends negotiate `felix-internal/1`; the client-facing endpoint
   negotiates none, so a client pointed at this port fails in the TLS handshake
   before a frame is read.
3. **A distinct magic** (`FLXI` against the client protocol's `FLX1`), so a
   misdirected frame fails to decode rather than parsing into something
   plausible.

All three stop *accidents*. What stops an attacker is **mTLS**, configured
with `FELIX_INTERNAL_TLS_CERT`, `_KEY` and `_CA` (#125): every peer connection
is mutually authenticated against the configured CA, and the certificate's DNS
name is checked against the node id in both directions. A peer with no
certificate, an untrusted or expired one, or one issued to a different name is
refused before any request is read.

**Without those three variables, the security boundary is the network.** The
transport then runs encrypted but unauthenticated (brokers present self-signed
certificates and accept any), and anyone who can reach the peer port is a peer.
A broker refuses to start in this mode unless
`FELIX_INTERNAL_ALLOW_UNAUTHENTICATED=true` is set. Every abuse case below should be read against the mode in use:
under mTLS they describe what a *compromised broker* can do; without it, what
any *reachable* attacker can do, because those are then the same thing.

## Identity

Under mTLS, identity is the certificate. The listener checks the `node_id` a
peer claims in `Hello` against the DNS name on the certificate it presented,
and refuses a mismatch with `Unauthorized` and a closed connection; the
dialling side verifies the listener's certificate against the node id it meant
to reach, so a catalog entry that has been reassigned fails in the handshake
rather than after a `HelloOk`. A broker can therefore speak only as the name
its certificate carries, which is what makes the catalog's node ids trustworthy
across the peer link.

Holding a certificate from the CA is not enough on its own. Every request
before an accepted `Hello` is refused and the connection closed, so a peer
cannot skip the identity check and act on fences, replication, Raft or
forwards under no name (#2819). The node id is bound once per connection, and
a Raft message that names another broker as its sender is refused. A Raft
message is also refused unless its sender is a voter or learner of the
receiving member's own effective or committed membership, so a broker that was
never in a group's membership log cannot raise a member's term, take its vote
or truncate its log (#2909). A new member is always in that membership before
it needs authority: it joins as a learner whose entry the leader appends first,
and it votes or leads only after a joint change that names it. A copy with no
membership yet cannot know its leader, so it takes a message only from a
broker in the group now: one the control plane's placement or target names,
or a voter the group's leader last reported for this epoch. The voter report
covers a leader the placement has already moved off while it adds the new
member. The control plane takes voters only from a leader its target names
under that leader's own copy id, or, between a set change and its new
target, from a broker still in the set that the kept voters name. A broker
moved off the set cannot report itself back in. An outsider cannot form a group of its own on a new, wiped or
re-formed copy, and a broker placed earlier in the epoch and since removed
cannot write a new copy's first membership. Any member also takes a message
from a broker the placement or target names now, so a member that missed the
change adding a new member is caught up by it when it leads. A broker removed
from the placement and the target stays admitted to a blank copy until the
group's membership drops it and the leader reports the new voters, not from
the placement change; after that it is in neither set.
Both sets come from the broker's feed of the control plane and lapse a minute
after its last answer: while the feed is down a member hears only from its
own membership, and a blank copy from no one.

Without mTLS, `Hello` carries a `node_id` and nothing verifies it. The check
runs in the other direction only, `HelloOk`'s id against the node dialled,
and an inbound peer's claimed identity is not used for any decision, which is,
in a narrow sense, a mercy: nothing is granted on the strength of a name nobody
verified.

## Abuse cases

### 1. Publish to any tenant, through the forwarding path: **mitigated (#503)**

A forwarded publish or cache operation carries the client's own bearer token,
and the owner verifies it itself (against the tenant's keys, for the action
the request performs on the stream or cache it names) before it writes
anything (`serving/forward/owner.rs`, `ForwardingHandler::authorize`). A forward with
no credential, a credential that does not verify, or one that does not allow
the action is refused `Unauthorized`. The legacy credential-less kinds are still
decoded, so the refusal is typed rather than a decode failure, but they are
refused all the same.

So the owner's write depends on what the *client* was entitled to, not on
whether the forwarder checked. That is the control #128's acceptance criteria
asked for, *"peer authentication alone is not treated as authorization for
arbitrary tenant operations"*, and it holds today, before #125 and #126 land,
because it does not rest on knowing who the forwarder is at all.

What it does not do: a compromised forwarder that holds a *client's* valid
token can still forward what that client could have published. That is the
client's authority, correctly applied; the token's lifetime and scope bound it.

With `FELIX_TLS_CLIENT_CERT_BIND_SUBJECT=true` the owner also checks the
token's binding to a client certificate (#2812). The forward carries the chain
the client presented in a `ClientCertified` envelope, and the owner verifies
it against its own client CA, at its own clock, before the same subject check
a direct client gets (`BrokerAuth::authenticate_forwarded`). A forward without
a chain, or with one the CA did not issue or that names someone else, is
refused `Unauthorized`. So a forwarding broker that does not bind, a peer that
asserts a subject without a certificate, and a token used without its
certificate are all refused by the owner.

Residual: a certificate is public, so a compromised broker that was shown a
client's token was also shown its chain, and can replay both until the token
or the certificate expires. Closing that needs proof of possession from the
client, such as a statement the client signs with its certificate key that the
owner can verify, which needs client changes.

**The forwarder's identity is not checked against the cluster (#2920).** A
broker holding a certificate from the internal CA is served as a forwarder
whether or not the control plane has registered it, and there is no sound
check to add. Any broker may forward, so the set to check is every registered
broker, and the owner's copy of it comes from its feed of the
control plane, which hears of a new broker after that broker starts forwarding.
A check against it would refuse real brokers. Asking the control plane on a
miss would not refuse them, but it would have to admit the forward when the
control plane does not answer, so it closes nothing while the control plane is
down. Without mTLS the name it would check is unverified anyway.

Such a check would close little, because a forward carries no authority of
its own: the write, the publisher recorded and any lease token minted all
come from the credential the owner verifies. A certificate holder outside the
cluster can write only what a client token it holds allows, which it could
also write by connecting to the client port with that token. The forward path adds
only the replay above: with subject binding on, a stolen token
and the client's public chain pass the owner's check without the client's
private key. That is the same residual a compromised member broker has, and
proof of possession from the client closes it for both.

### 2. Write arbitrary bytes into a shard's log, through replication: **mitigated**

A broker keeps no hybrid replica. Every hybrid replication, fence, seal and
election request (`ReplicateRecords` and its variants, the bootstraps,
`ReplicateRebuild`, `ReplicateFetch`, `Fence`, `PreVote`, `SealFence`,
`SealAck`, and anything inside `FromCopy`) is routed to the replication engine
(`services/felix-broker-service/src/node/peer_dispatch.rs`), which refuses it
`Unavailable` from any sender and touches no log (`StreamEngine::handle`,
`services/felix-broker-service/src/shards/engine.rs`).
`every_hybrid_request_is_refused_from_any_sender` holds each kind to that. The
kinds stay decodable until #2263 removes them from the wire.

Replication travels as Raft messages, and a Raft message is refused unless its
sender is in the group's membership or, for a blank copy or a member that
missed a change, named by the control plane (case 9, #2909). A member of the
group can still append whatever a Raft leader of it could.

### 3. Discard a follower's log, through bootstrap: **mitigated**

`ReplicateBootstrap` and `ReplicateRebuild` are refused like every other
hybrid request (case 2). On Raft, a snapshot replaces a copy's
base only from a sender the case 9 checks admit, and a member truncates its
log only for a leader of a term at least its own.

### 4. Memory exhaustion through declared lengths: **mitigated**

Decoding validates before allocating. `MAX_BODY_BYTES` (64 MiB) bounds a frame
before a buffer is sized from it; `MAX_BATCH_PAYLOADS` (65,536) bounds the
payload count, and the decoder additionally refuses a declared count larger than
the remaining bytes could describe (`declared > body.remaining() / LEN_PREFIX`),
so a small frame cannot claim a large array. `MAX_IDENT_BYTES` (512) bounds
tenant, namespace and stream names.

The fuzz target added in #480 exercises exactly this and found nothing.

### 5. Resource exhaustion through connections: **mitigated**

Per connection, QUIC caps concurrent streams at `max_streams` (default 1024) and
applies flow-control windows.

The connection count is bounded too, since #504: `PeerServer::serve` admits at
most `FELIX_INTERNAL_MAX_INBOUND_CONNECTIONS` (512) in total and
`FELIX_INTERNAL_MAX_INBOUND_PER_SOURCE` (16) from any one address, so neither a
hostile caller nor a peer looping on a reconnect bug can take the listener.
The total alone would not do it: one source would still starve every other
broker before anyone noticed. A broker with a Raft control listener
(`docs/internal-protocol.md`, "Raft control listener") counts the total
across both listeners and the per-source limit on each separately, so a
source can hold up to twice the per-source limit, and the total still caps
the listener.

`max_inflight_per_peer` is a separate control and does not help here: it is an
*outbound* shed, applied by this broker's pool to requests it is sending.

### 6. Amplification: **low**

A request produces at most one response, and responses are small except for
bootstrap offers, which carry an offset rather than data. The internal protocol
has no request that returns bulk data to the caller; replication pushes rather
than pulls. There is no amplification vector of note.

### 7. Replay: **partly mitigated, by accident**

Nothing in the protocol is nonce-protected. What limits replay is that the
operations are close to idempotent: a replayed hybrid replication request is
refused like any other (case 2), and a replayed Raft append is matched against
the log by term and index; a replayed plain
`ForwardPublish` **is not**. It appends again.

Idempotent producers (#422) cover forwarding too. A forward that carries a
producer id and sequence travels as `SequencedForwardPublish` to an owner that
advertised `SEQUENCED_FORWARDS` (with no header block, as
`PlainSequencedForwardPublish` to one that also advertised
`PLAIN_SEQUENCED_FORWARDS`, and with each record at its own sequence as
`RecordSequencedForwardPublish` to one that advertised
`RECORD_SEQUENCED_FORWARDS`), and the owner deduplicates it exactly as it
does a direct publish, so a replay of one is recognised and not written again.
What stays open is a plain, non-idempotent forward: it has nothing to
deduplicate against, so a replay still duplicates records. That is within the
delivery guarantee Felix documents (`AtLeastOnce`) but is a capability an
attacker has for free.

### 8. Stream exhaustion and malformed payloads: **mitigated**

An undecodable frame ends the stream rather than desynchronising it, and since
#496 a frame with an unknown *kind* is stepped over and refused without dropping
the connection. Neither leaves the reader mid-frame.

## Summary

| # | Abuse case | Status | Owner |
|---|---|---|---|
| 1 | Publish to any tenant via forwarding | Mitigated: the owner verifies the client's credential (#503) and, when it binds subjects, the client's certificate chain (#2812); mTLS proves which broker forwarded it (#125). A forwarder is not checked against the registered brokers (#2920), so any holder of an internal certificate, registered or not, can replay a token and chain it holds until either expires | None |
| 2 | Inject records via replication | Mitigated: hybrid replication, fence, seal and pre-vote requests are refused from any sender (#2920); Raft messages are refused from a broker outside the group's membership (#2909) | None |
| 3 | Truncate a follower via bootstrap | Mitigated: hybrid bootstraps and rebuilds are refused; Raft snapshots only from an admitted sender | None |
| 4 | Memory exhaustion via lengths | Mitigated | None |
| 5 | Connection exhaustion | Mitigated: accept-side caps, total and per source (#504) | None |
| 6 | Amplification | Low | None |
| 7 | Replay of a forwarded publish | Mitigated for idempotent producers (`SequencedForwardPublish`, deduplicated by the owner); **unmitigated** for plain forwards | None |
| 8 | Malformed frames | Mitigated | None |
| 9 | A non-member broker acts on a Raft group or replica set under its own name (including the seal `sealer` copy id, which the receiver takes from the request) | Mitigated: vote, pre-vote, append, snapshot, transfer, written and read index are refused unless the sender is in the member's effective or committed membership, or, for a blank copy or a member that missed a change, in the group now by the control plane's placement, target or reported voters, as of a feed answer under a minute old (#2909) | #2921 |

## Residual risk and operating assumptions

**Configure mTLS.** Without `FELIX_INTERNAL_TLS_*` (and so with
`FELIX_INTERNAL_ALLOW_UNAUTHENTICATED=true`) the peer port must be treated as a
trusted network, reachable from other brokers and nothing else,
which is an operational control rather than a product one. With it, a peer is a
broker holding a certificate the cluster's CA issued to its own node id, and
reachability is no longer the boundary.

Connection admission is bounded independently of authentication, because an
authenticated peer looping on a bug exhausts a listener just as a hostile one
does: `FELIX_INTERNAL_MAX_INBOUND_CONNECTIONS` caps the listener and
`FELIX_INTERNAL_MAX_INBOUND_PER_SOURCE` caps any single source.

Tenant authority across a forward is no longer one: the owner verifies the
client's credential itself, so authenticating the peer is about *who is
calling*, not about what may be written.

The milestone signal for this review is *"no unauthenticated internal RPC and no
unencrypted cluster-internal link"*. Both halves are satisfied for a cluster that
configures certificates: QUIC requires TLS, so the link was never unencrypted,
and #125 closed authentication. It is **not** satisfied by default. Without the
three variables the peer link is still encrypted but unauthenticated, which is
why a broker refuses to start without
`FELIX_INTERNAL_ALLOW_UNAUTHENTICATED=true` and why every case above is written against both modes.
