# Control-plane Raft member incarnations (design note, #2911)

Status: proposal. Nothing here is implemented. It needs three decisions
(listed at the end) before code, and one of them changes behaviour the TLA
model checks.

## What a stale incarnation can do today

A control-plane Raft member is named by its id alone. Under peer mTLS the
certificate binds the caller to that id (`raft/peer.rs`, `require_member`),
and every Raft RPC names the id it is meant for (`TARGET_HEADER`, checked by
`require_target` at `services/felix-controlplane-service/src/raft/peer.rs:632`
and sent at `services/felix-controlplane-service/src/raft/network.rs:204`). Neither check can tell two processes with
the same id apart. The membership record holds an address and nothing else
(`Node = openraft::impls::BasicNode`, `services/felix-controlplane-service/src/raft/types.rs:29`; stored as
`wire::Node { addr }`, `services/felix-controlplane-service/src/raft/wire.rs:111`).

So when member 3's volume is wiped and a new process (call it 3b) starts
empty under id 3, an old process of id 3 (3a) that is still alive with a
valid certificate is, to the group, also member 3:

- A candidate whose `FELIX_RAFT_PEERS` entry, or DNS, still
  reaches 3a gets 3a's vote, from 3a's old stored vote and log.
- A leader that reaches 3a counts 3a's
  acknowledgement as member 3's toward a commit.
- 3a can ask for votes with its old log, and the others
  grant them by the usual log and term checks.

Both are then counted as member 3, each from its own durable history. Raft
needs one history per voter, so this breaks it. With members A, B and 3,
where A's route to "3" reaches 3a and B's reaches 3b (a stale address on one
member, or a partition that leaves each side one of them):

1. 3b catches up past its floor and votes again.
2. A leads, appends `e`, and 3a acknowledges it. `e` commits on {A, 3a} and
   the client is told it is written.
3. B times out and asks 3b, whose log lacks `e`, for its vote. B wins on
   {B, 3b} and truncates `e` when A returns.

The same two halves can also elect two leaders in one term (3a votes for A,
3b votes for B). Either way an acknowledged control-plane write can be lost.

The floor rule and the withheld vote (`raft/join.rs`, `enter_group`) do not
help: they protect 3b from forgetting 3a's promises, but they assume 3a is
gone. Today the only defence is operational: one certificate per
incarnation, and the old leaf's fingerprint in `FELIX_RAFT_TLS_REVOKED` on
every member. Once that is in place 3a's handshakes fail in both directions
and it counts for nothing.

## Proposed shape

Like the broker's storage identity (`<data dir>/storage-id`, see
`docs/internal-protocol.md`, "Storage identity") and KIP-853's directory id.

1. **An incarnation per data dir.** 16 random bytes, created the first time
   the member's store is created and kept with it. A wiped dir gets a new
   one.
2. **The membership records it.** `Node` becomes
   `MemberNode { addr, incarnation: Option<[u8; 16]> }`, and `wire::Node`
   gains `#[serde(default)] incarnation`. The membership is JSON in the log
   and the snapshot (`services/felix-controlplane-service/src/raft/store.rs:303`), so old entries still read, as
   `None`.
3. **Every Raft RPC names both ends.** The sender adds
   `x-felix-raft-target-incarnation` from the target's `MemberNode`, which
   openraft passes to `new_client`, and `x-felix-raft-incarnation` with its
   own.
4. **The receiver checks its own incarnation first.** A request naming a
   target incarnation other than its own gets a 503, like `require_target`.
   So a leader or candidate that holds the current membership never counts
   3a's answer. A request with no target
   incarnation (old sender, or a membership entry without one) is served.
5. **The receiver checks the sender against retired incarnations, not the
   current one.** A follower that is behind may still hold the old
   membership. If it refused every sender that did not match, a 3b that
   becomes leader could never bring it up to date. So each `MemberNode` also
   keeps the incarnations it replaced (`retired`), and only those are
   refused. Since the set only grows, a member that is behind is less strict,
   never wrongly strict.
6. **A rejoin replaces the incarnation.** 3b starts empty, withholds its
   vote and learns its floor as today. It then asks the leader, on the
   leader route, to record its new incarnation. The leader proposes
   `change_membership(ChangeMembers::SetNodes({3: MemberNode { addr,
   incarnation: 3b, retired: [.., 3a] }}), true)`. In openraft 0.10.2 a node
   edit keeps the voter sets, so this is one entry, never a joint
   configuration. Once the entry is in the leader's log, the leader's sends
   to 3 name 3b. 3b refuses anything aimed at 3a, so it must do this
   before it can catch up, and it votes again only once the entry has
   committed and it has applied past it.

## Upgrade

A data dir with Raft state and no incarnation gets one on its first start
under the new build and keeps it. A membership entry without an incarnation
for a member means "not yet recorded", and the member claims it the same way
as a rejoin, except that the leader takes the first claim for a slot that
holds `None` without needing a retired value. No node stops for lack of an
incarnation, and an old build peer is served (headers absent) exactly as
before. Under such a mixed group the protection is the same as today's until
every member has recorded its incarnation, so `FELIX_RAFT_TLS_REVOKED` stays
the defence during the rollout and stays supported afterwards.

## Decisions needed

1. **Who may replace an incarnation.** With mTLS, the leader can require the
   caller's certificate to name the slot. That stops another member, but a
   live 3a holds the same certificate and could claim the slot back. The
   proposal relies on two rules: only a member that holds no Raft state, or
   is still withholding its vote after a wipe, asks; and the leader refuses
   any claim naming an incarnation in `retired`. That covers a stale honest
   process. It does not cover a compromised one, which can just generate a
   fresh incarnation. Is that the intended boundary, or should a rejoin need
   the operator token (`FELIX_OPERATOR_TOKEN_SHA256`), like the floor
   waiver? Token-only groups get nothing from this either way, because their
   members are not bound to an id.
2. **Membership now changes on a wipe.** `docs/metadata-raft-design.md`
   ("Rejoining after a lost volume") says membership never changes on a
   rejoin, and the floor configs in `docs/formal/FelixRaftPlacement.tla`
   (`FelixRaftPlacementSameId*.cfg`) model the wipe that way. Adding a
   `SetNodes` entry to the rejoin, and gating 3b's vote on it, changes
   modelled behaviour. The model also has no stale process running beside
   its successor, so it should gain one, with a config that shows the lost
   write without the check, before this ships. openraft's own docs warn
   that misused `SetNodes` can split the brain. Here the voter set and the
   address do not change, only who may answer at them, but the model
   should be what settles that.
3. **Rejoin needs a leader at or above the floor.** If the leader that took
   the claim is deposed before the entry commits, the entry can be
   truncated, and 3b keeps refusing the new leader's requests aimed at 3a.
   3b must then claim again from the new leader. Asking only a leader at or
   above the floor, and retrying on a leader change, covers this. It is a
   liveness point, but it needs a test.

## Size and tests

About 900 lines with tests and docs: the node type and wire (`types.rs`,
`wire.rs`, the 17 `BasicNode` uses), the incarnation in the store, two
headers and two checks (`network.rs`, `peer.rs`), the claim route and its
call from `join.rs`, and the upgrade rule.

Tests, each of the first two failing without the check:

- A candidate and a leader that hold membership `3 -> 3b` send a vote and an
  append to a process holding `3a`, and both are refused (503), so neither
  counts.
- A vote request and an append from `3a` to a member whose membership retired
  `3a` are refused.
- A member wiped and restarted gets a new incarnation, claims it, catches up
  and votes, and the membership then names the new incarnation and retires
  the old one.
- A follower holding the old membership still takes appends from `3b` as
  leader.
- A store with no incarnation opens, gets one, and a membership entry without
  one decodes as `None`.

Docs: `docs/metadata-raft-design.md` (rejoin and peer auth), the threat
model's open item, `docs-site/.../security/hardening.md` (the revocation
step), and the operator runbook for a wipe.
