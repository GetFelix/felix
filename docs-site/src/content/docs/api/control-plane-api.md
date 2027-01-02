---
title: "Control Plane API"
---

The control plane holds the cluster's metadata (tenants, namespaces,
streams, caches and nodes) behind a REST API, decides shard placement, and
publishes the assignment feed brokers follow. It is never on the data path.
This page documents its endpoints and how brokers and operators use them.

Every route is plain HTTP and JSON under `/v1`. The control plane also serves
its OpenAPI document at `/v1/openapi.json`. A browsable reference page exists
but is off by default; see [Viewing the API document](#viewing-the-api-document).

## Authentication and Token Exchange (HTTP)

Felix uses upstream OIDC JWTs for authentication and exchanges them for tenant-scoped Felix tokens. Brokers validate Felix tokens locally.

### POST /v1/tenants/{tenant_id}/token/exchange

Exchange an upstream OIDC token for a Felix token.

**Request**:

```http
POST /v1/tenants/{tenant_id}/token/exchange
Authorization: Bearer <oidc_jwt>
Content-Type: application/json

{
  "requested": ["stream.publish", "stream.subscribe", "cache.read"],
  "resources": ["namespace:t1/payments", "stream:t1/payments/orders/*"]
}
```

**Response**:

```json
{
  "felix_token": "<jwt>",
  "expires_in": 900,
  "token_type": "Bearer",
  "refresh_token": "<opaque>",
  "refresh_expires_in": 2592000
}
```

`requested` and `resources` can only narrow the permissions RBAC grants, as a
cross product of actions and resources. `permissions` narrows by
`action:object` pairs, each on its own, so a token can subscribe to one
stream and publish to another:

```json
{
  "requested": [],
  "permissions": [
    "stream.subscribe:stream:t1/rooms/a",
    "stream.publish:stream:t1/rooms/b"
  ]
}
```

`permissions` must come with `"requested": []` and no non-empty `resources`,
or the request is a `400`; a pair that does not parse is a `400` too. The empty
`requested` makes an older control plane, which ignores `permissions`, refuse
instead of minting full rights. With the Raft store a pair narrowing is a `409`
until every member supports it. If nothing is left, the exchange returns `403`.
`audience` picks who the token is for: `felix-broker` (the default) or
`felix-controlplane` for this API. Only one of the two accepts a given token.

`actor_token` (RFC 8693) is for a gateway that will delegate the token it is
exchanging for: its own `felix-controlplane` token, holding
`token.delegate:tenant:{tenant_id}`. The broker token then carries
`may_act: {"sub": "<gateway principal>"}`, and so does every token refreshed
from it, and only that gateway can pass it to `/token/delegate`.
`actor_token_type` is optional and must be
`urn:ietf:params:oauth:token-type:jwt`. An `actor_token` with
`"audience": "felix-controlplane"` is a `400`. One that does not verify for the
tenant (bad signature, expired, another tenant or audience), lacks
`token.delegate`, was issued before a revocation of the gateway, or belongs to
a gateway current RBAC no longer grants `token.delegate` is a `403` with code
`actor_refused`. `/token/delegate` answers the same code when the caller's own
token was issued before a revocation of it or RBAC no longer grants it
`token.delegate`. Either way, mint a new gateway token and retry:

```json
{"code": "actor_refused", "message": "invalid actor token", "request_id": null}
```

That code means the gateway's own token was refused. A user who lacks
permissions still gets a `403` with code `forbidden`, so a gateway can tell the
two apart by `code` without reading `message`. With the Raft store it is a
`409` until every member supports it.

A delegating gateway gets the broker token for its own shared connections
by sending `{"requested": [], "permissions": []}`. For a
principal that holds `token.delegate:tenant:{tenant_id}`, that mints a
connection-only token: the gateway's `sub` and no permissions, so it opens a
connection and can do nothing on it. Refreshing it checks `token.delegate`
again. For anyone else, asking for nothing is still a `403` with code
`forbidden`, as is a gateway's ordinary exchange that ends up empty.

### POST /v1/tenants/{tenant_id}/token/refresh

Trade a refresh token for a new Felix token without going back to the IdP.

```http
POST /v1/tenants/{tenant_id}/token/refresh
Content-Type: application/json

{ "refresh_token": "<opaque>" }
```

The answer has the same shape as the exchange's. A refresh token works once;
each refresh returns its replacement. The chain lasts
`FELIX_REFRESH_TOKEN_TTL_SECONDS` (30 days by default) from the exchange, and a
replacement expires when the chain does, so `refresh_expires_in` counts down.
The access token a refresh mints expires by then too. A chain with no IdP token
behind it, such as a broker's node credential, slides instead: each refresh
starts a full TTL.
The token keeps the audience its exchange chose, and naming a different
`audience` is a `400`.

The exchange's `expires_in` is shorter than the access TTL when the IdP token
expires sooner, since the Felix token never outlives it. The issuer's
`refresh_ttl_seconds` and the IdP token's `felix_refresh_ttl` claim (seconds)
can shorten the chain but never lengthen it. When the shortest of the three is
0, the exchange answers without `refresh_token` and `refresh_expires_in`. A
malformed `felix_refresh_ttl` refuses the exchange with `401`.

### POST /v1/tenants/{tenant_id}/token/delegate

An RFC 8693 token exchange for a gateway acting for its users: trade a user's
broker token for one that names the caller as its actor, so a broker that binds
tokens to client certificates accepts it on the gateway's certificate.

```http
POST /v1/tenants/{tenant_id}/token/delegate
Authorization: Bearer <caller's felix-controlplane token>
Content-Type: application/json

{
  "grant_type": "urn:ietf:params:oauth:grant-type:token-exchange",
  "subject_token": "<user's felix-broker token>",
  "subject_token_type": "urn:ietf:params:oauth:token-type:jwt",
  "permissions": ["stream.subscribe:stream:t1/app/alice-feed"]
}
```

```json
{
  "access_token": "<jwt>",
  "issued_token_type": "urn:ietf:params:oauth:token-type:jwt",
  "token_type": "Bearer",
  "expires_in": 900
}
```

The caller needs `token.delegate:tenant:{tenant_id}`; `tenant.manage` does not
imply it. The subject token must be a broker token of the same tenant that is
not already delegated, and its `may_act` must name the caller: it has to come
from an exchange (or a refresh of one) that sent the caller's token as
`actor_token`. A subject token with no `may_act` is refused. The result has the subject token's `sub`, `act:
{"sub": "<caller>"}`, and its permissions or the subset `permissions` keeps
(never wider). It expires no later than the subject token. `subject_token_type` and
`permissions` are optional. No refresh token is issued.

`400` for a wrong `grant_type` or `subject_token_type` or a malformed
permission, `401` for a missing or invalid caller token, `403` when the caller
lacks the permission, the subject token does not verify, is already delegated
or was not minted for the caller, or nothing is left after narrowing.

### Configuring Allowed IdPs

IdP allowlists are stored per tenant in the control plane database (`idp_issuers` table). You manage them through the admin HTTP endpoints below, or directly in the store for tests and dev.

Required fields:
- `issuer` (iss)
- `audiences` (allowed `aud` values)
- `subject_claim` (default `sub`)
- optional `groups_claim`
- one key source: `discovery_url`, `jwks_url`, or `jwks` (the public keys inline,
  as a JWKS document, so the control plane never fetches for the issuer)
- optional `single_use_jti` (accept each token's `jti` once) and
  `max_token_lifetime_seconds` (refuse a token whose `exp - iat` is larger)
- optional `refresh_ttl_seconds`: the longest refresh chain an exchange of this
  issuer's tokens starts, never past `FELIX_REFRESH_TOKEN_TTL_SECONDS`. `0`
  issues no refresh token. Setting it needs every control plane member at
  metadata level 59 (`409` until then)

### Admin API: IdP Issuers

IdP issuer admin endpoints require `tenant.manage` on `tenant:{tenant_id}`.
That is enough to add an issuer no other tenant trusts. Changing an existing
issuer's keys (`jwks_url`, `discovery_url`, `jwks`), its `single_use_jti`,
`max_token_lifetime_seconds` or `refresh_ttl_seconds`, `audiences` or
`claim_mappings`,
registering an issuer another tenant already trusts, and deleting an issuer
also need `tenant.manage:cluster:*`, because those settings decide which
principals and groups the issuer's tokens become.

Create or update an issuer for a tenant:

```http
POST /v1/tenants/{tenant_id}/idp-issuers
Content-Type: application/json

{
  "issuer": "https://login.microsoftonline.com/<tenant>/v2.0",
  "audiences": ["api://felix-controlplane"],
  "discovery_url": null,
  "jwks_url": null,
  "claim_mappings": {
    "subject_claim": "sub",
    "groups_claim": "groups"
  }
}
```

Discovery and JWKS URLs must be `https` (plain `http` only on a loopback host,
unless `FELIX_CONTROLPLANE_OIDC_ALLOW_INSECURE_HTTP=true`), and the issuer must
not contain `#`.

An issuer can carry its keys inline instead:

```json
{
  "issuer": "https://ca.cluster.internal",
  "audiences": ["felix-controlplane"],
  "jwks": {"keys": [{"kty": "EC", "kid": "2026-11", "crv": "P-256", "x": "...", "y": "..."}]},
  "single_use_jti": true,
  "max_token_lifetime_seconds": 120
}
```

`jwks` excludes `jwks_url` and `discovery_url`. It holds 1 to 16 RSA or EC
keys with distinct `kid`s, so a rotation can overlap two. With
`single_use_jti` (which needs a `max_token_lifetime_seconds` of at most 600) a token exchanges once across the whole control plane. Each
exchange records the token's `jti` in the replicated metadata log before it
answers, so a replay to another replica, after a restart, or after a leader
change is refused with `401`. Until every control plane member is at metadata
level 58 such a token is refused with `409`. See
[Auth](https://github.com/GetFelix/felix/blob/main/docs/auth.md#admin-api-preferred)
for the details and limits.

Delete an issuer:

```http
DELETE /v1/tenants/{tenant_id}/idp-issuers/{issuer}
```

### Admin API: RBAC

RBAC endpoints are split by capability:

- `GET /v1/tenants/{tenant_id}/rbac/policies` -> requires `rbac.view`
- `GET /v1/tenants/{tenant_id}/rbac/groupings` -> requires `rbac.view`
- `POST /v1/tenants/{tenant_id}/rbac/policies` -> requires `rbac.policy.manage`
- `POST /v1/tenants/{tenant_id}/rbac/groupings` -> requires `rbac.assignment.manage`
- `DELETE /v1/tenants/{tenant_id}/rbac/policies` -> requires `rbac.policy.manage`
  (body: the rule, as for `POST`; `404` if absent)
- `DELETE /v1/tenants/{tenant_id}/rbac/groupings` -> requires `rbac.assignment.manage`
  (body: the grouping, as for `POST`; `404` if absent)

Removing a policy or a grouping also revokes the broker tokens of everyone the
rule reached, so their open streams end and they authenticate again under the
rules as they are now. A rule that reached an IdP group revokes the whole
tenant, and so does deleting an IdP issuer or narrowing or replacing what it
trusts (an audience dropped, the subject or groups claim changed, `jwks_url`
or `discovery_url` changed, or an inline `jwks` key removed; adding an audience revokes nobody). The change and
its revocation are one write, so a failed request changed nothing and is safe
to retry. `refresh-tokens/revoke` with `"principal_id": "*"` revokes a whole
tenant by hand. See [Revoking a principal](https://github.com/GetFelix/felix/blob/main/docs/auth.md#revoking-a-principal).

- `GET /v1/principal-revocations/changes?since=<n>` -> requires
  `node.view:cluster:*`. The feed brokers poll: `{"items": [{"seq",
  "tenant_id", "principal_id", "revoked_at"}], "next_seq"}`, each principal
  once at its latest revocation, `principal_id` `*` for a whole tenant.
- `GET /v1/tenants/{tenant_id}/principal-revocations/changes?since=<n>` ->
  requires `rbac.view` on the whole tenant (`tenant:{tenant_id}`). The same
  feed with only that tenant's rows. `next_seq` counts every tenant's
  revocations, so a page can be empty while more follow: read on until
  `next_seq` stops moving. Always continue from the `next_seq` returned, even
  if it is lower than the last one: a `since` past the end is answered from the
  start.

### Audit log

- `GET /v1/audit?after=<seq>&limit=<n>` -> requires `audit.view:cluster:*`.
  Up to `n` (default 100, at most 1000) records after `seq`, oldest first:
  `{"records": [{"seq", "at_ms", "member", "listener", "peer", "method",
  "route", "path", "tenant", "subject", "actor", "cert_sha256", "credential",
  "status", "refusal", "suppressed"}], "oldest_seq", "last_seq"}`. Fields
  that do not apply are left out. See [Audit log](/security/audit-log/).

### Admin API: Refresh-token revocation and signing keys

Both require `tenant.manage` on `tenant:{tenant_id}`.

- `POST /v1/tenants/{tenant_id}/refresh-tokens/revoke` with
  `{"principal_id": "..."}` ends every refresh chain the principal holds and
  revokes its broker tokens: brokers end the streams they opened within about
  one sync interval. `409` when some control-plane member predates
  revocations; the call is safe to repeat.
- `GET /v1/tenants/{tenant_id}/signing-keys` lists the current key and the
  keys that only verify.
- `POST /v1/tenants/{tenant_id}/signing-keys` stages a new key: published, not
  signing.
- `POST /v1/tenants/{tenant_id}/signing-keys/{kid}/activate` makes it sign.
- `DELETE /v1/tenants/{tenant_id}/signing-keys/{kid}` retires a key that no
  longer signs (`409` for the current one).

The waits between the steps are in the auth design doc's rotation section.

### Admin API: Tenant encryption keys

A tenant's data is stored in the clear until it has an encryption key. Each
key is a post-quantum hybrid key pair whose private half is sealed under the
cluster's root key; the control plane holds only the root's public half
(`FELIX_ENCRYPTION_ROOT_PUBLIC_KEY_FILE`), or seals through an OpenBao or
Vault transit key (`FELIX_ENCRYPTION_TRANSIT_ADDR`), and stores only the
sealed form.

- `POST /v1/tenants/{tenant_id}/encryption-keys` -> requires `tenant.manage`
  on `tenant:{tenant_id}`. Generates a new key version and makes it current:
  `201 {"current": "<kid>", "keys": [{"kid", "sealed", "created_at_secs"}]}`.
  `404` with code `not_enabled` when no root key is configured; `409` until
  every control-plane member is at metadata level 65, and `409` once the
  tenant holds 16 key versions. Retired versions do not count, so a retire
  frees a slot. `503` with code `not_ready` while the
  metadata group has not recorded its identity. The first key turns
  encryption on: a stream or cache created after this answers is encrypted
  from its first segment, once every broker and control-plane member is on 0.9
  and `encrypted_storage` is finalized. A durable broker without a root key
  opens no shard of the tenant from then on and is given no new one, so give
  enough brokers for the replication factor the root key first, and better all
  of them. These segments can still be written in the clear:
  - a shard that opens on a broker before its heartbeat has told it that
    `encrypted_storage` is finalized
  - a shard that was already open, or that was assigned before the key was
    added and opens before the broker's next key refresh that lists the key.
    That is normally one `FELIX_CONTROLPLANE_SYNC_INTERVAL_MS`, and longer on a
    broker that cannot reach the control plane, or is answered by a member that
    lags
  - a shard on a broker without a root key that had never seen any encrypting
    tenant before going down, when the cluster's very first tenant encryption
    key is added while that broker is down and it starts from its saved view
    while the control plane is away (once a broker has ever seen encryption in
    the cluster, it holds unconfirmed tenants until the control plane answers).

  As soon as a broker with the root key has both finalized `encrypted_storage`
  and applied the key, open shards install a keyring live without closing and
  seal segments and snapshots written from then on (while a durable broker
  without a root key closes any open shard of the tenant). Pre-key segments
  remain readable until retention or `felix-broker reencrypt` replaces them.
- `GET /v1/tenants/{tenant_id}/encryption-keys` -> requires
  `node.view:cluster:*`. The sealed keys, for brokers; `404` when the tenant
  has none.
- `GET /v1/encryption-keys` -> requires `node.view:cluster:*`. Every
  tenant's sealed keys in one read, `{"tenants": {"<tenant_id>": {...}},
  "root": "<root key id>"}`; a tenant with none is absent. `root` is the id
  of the root key the answering member seals new keys under, absent when it
  has none. A broker reads this at start and on each refresh. From metadata
  level 67 the answer also carries `seq`, the key counter: it goes up by one
  with every key added and with every import, and the keys in the answer are
  at least as new as that value. A
  version that is no longer current carries `superseded_seq`, the counter
  value of the add that replaced it; a version replaced before level 67 has
  none. A tenant with retired versions lists them as
  `"retired": [{"kid", "created_at_secs", "retired_at_secs"}]`, with no
  sealed form; the field is absent while empty. A retire raises `seq` too.
- `GET /v1/tenants/{tenant_id}/encryption-keys/{kid}/retirement` -> requires
  `node.view:cluster:*` or `tenant.manage:cluster:*`. Read only: whether
  version `kid` could be retired now, as
  `{"kid", "retirable", "blocking": [{"node_id"?, "reason", "keyrings"?, "offloaded"?}]}`.
  Each entry names one reason: `metadata_level` (a member is below metadata
  level 68),
  `current`, `no_nodes`, and per node `old_build` (the node does not report
  `tenant_key_retire`, which brokers from 0.9 report),
  `never_reported`,
  `report_predates_rotation`, `incomplete`, `holds_keyrings`,
  `holds_offloaded` or `unsure`. A node declared dead is not counted. A
  version already retired answers `"retired": true` with nothing blocking.
  `404` for a missing tenant or version. What each reason means and how to
  clear it: [A tenant key version will not
  retire](/deployment/diagnosing/#a-tenant-key-version-will-not-retire). See
  [the retirement design](https://github.com/GetFelix/felix/blob/main/docs/tenant-key-retirement-design.md).
- `DELETE /v1/tenants/{tenant_id}/encryption-keys/{kid}` -> requires
  `tenant.manage:cluster:*`. Retires version `kid`: its sealed private half
  is removed from the store, so data wrapped only to it can no longer be
  opened by anyone who later gets the root key, and a tombstone keeps its
  id. **This cannot be undone.** The retirement check above is run again as
  the command applies, so a registration or a census that lands after the
  request still refuses it. `200` with the tenant's keys, the version under
  `retired`, also for a version already retired, which proposes nothing.
  `409` with the check's body (`"retirable": false` and the `blocking`
  list) when anything blocks it, nothing changed; a member below metadata
  level 68 shows as `metadata_level` there (`409` with code `conflict` if
  one drops below it after the check); `404` for a missing tenant or version. Each broker then
  drops its own copy of the version once a census of its own, taken after it
  saw the retire, finds nothing under it. Take new backups of broker data
  directories afterwards: a backup from before the retire opens only with
  the copy of the tenant keys inside it.
- `PUT /v1/tenants/{tenant_id}/encryption-keys/{kid}` -> requires
  `tenant.manage:cluster:*`. Body `{"sealed": "<base64>"}`: version `kid`'s
  key rewrapped under the root key the control plane now holds, one step of
  a root rotation. Only the wrap around the private half changes: the public
  half and the sealed private half must match the stored version byte for
  byte. The wrapped key that opens it is not checked, since the control
  plane cannot unwrap it; `felix-broker encryption-root rotate --check` with
  the new key file does. The version keeps its age and whether it is current. `400` when
  `sealed` is not that key pair, carries a different sealed private half, or
  is not under the current root; `404` for a missing tenant or version, or with code `not_enabled`
  when no root key is configured; `409` until every control-plane member is
  at metadata level 66.

Every admin endpoint needs a token minted with `"audience": "felix-controlplane"`.

The server enforces scope. Callers can only change rules and assignments
within their own RBAC scope (tenant, namespace, stream or cache).

Canonical object grammar for RBAC policy payloads:
- `tenant:{tenant_id}`
- `namespace:{tenant_id}/{namespace}` or `namespace:{tenant_id}/*`
- `stream:{tenant_id}/{namespace}/{stream}` or `stream:{tenant_id}/{namespace}/*`
- `cache:{tenant_id}/{namespace}/{cache}` or `cache:{tenant_id}/{namespace}/*`
- `cache:{tenant_id}/{namespace}/{cache}/{key}` or `.../{key_prefix}*`, with
  `cache.read` or `cache.write` only. The namespace and cache must be named,
  and the key may end in one `*` and contain none elsewhere.
- `cluster:*`, the cluster itself; see [Cluster membership](#cluster-membership)

Rejected on write:
- `tenant:*`
- non-tenant-scoped wildcards such as `stream:*/*`
- `cluster:*` from any tenant-scoped caller, since no tenant scope contains it

### Cluster membership

`GET /v1/nodes` lists registered brokers; `GET /v1/nodes/{node_id}` fetches one.
Both require `node.view:cluster:*`.

```http
GET /v1/nodes?lifecycle=live&region=us-west-2&label=rack%3Da1
Authorization: Bearer <felix-token>
```

Filters intersect, and repeating `label` requires all of them. Each entry pairs
the node record with why it is or is not a placement candidate. A broker marked
internal (`FELIX_NODE_ROLE=internal`, or patched with `"internal": true`) reports
`eligible: false` with a reason because it takes no tenant shards, while staying
`routable: true` while live or draining with a fresh heartbeat. `routable`
says whether brokers may still send it requests for the shards it leads: true
for a live or draining node whose heartbeat is inside the window.

```json
{ "items": [ { "node": { "node_id": "broker-1", "spec": { "advertise_addr": "10.0.0.4:7000", "region": "us-west-2" },
                         "status": { "lifecycle": "live", "incarnation": 3 } },
               "placement": { "eligible": false, "routable": false, "heartbeat_age_ms": 41200,
                              "reasons": ["last heartbeat was 41200ms ago, past the 15000ms timeout; expiry has not run yet"] } } ] }
```

A node's `spec` may also carry `client_addr`, the `host:port` Felix clients
connect to, and `kafka_addr`, the `host:port` Kafka clients are told to connect
to (present only on a broker running the Kafka listener; a hostname is
allowed, an IPv6 host must be bracketed). Both are omitted when unset.
It may also carry `zone`, the failure domain the broker registered from
`FELIX_NODE_ZONE`; placement spreads each shard's copies across zones. A broker
that sends none has no `zone` and is placed as if alone in its own. The zone
is read at registration only, so changing it means restarting the broker.

A node's `status` also carries `features`, the fleet features the broker
reported when it registered (omitted when none). `GET /v1/fleet/features`,
with the same permission, answers with the ones every live or draining broker
supports and the ones an operator has enabled:

```json
{ "supported": ["generation_start", "jump_hash_routing", "lease_free_reads", "majority_ack"],
  "enabled": [], "serving_nodes": 3 }
```

A broker reports twenty-nine features: `generation_start`, `majority_ack`,
`lease_free_reads`, `jump_hash_routing`, `atomic_commit`,
`publisher_principal`, `fenced_caches`, `stream_incarnations`,
`group_cursor_dependencies`, `cache_incarnations`, `head_trim`,
`raft_head_trim`, `record_headers`, `raft_record_headers`,
`raft_atomic_commit`, `raft_stream_purge`, `raft_consumer_groups`,
`raft_follower_read`, `raft_written_commit`, `raft_conditional_batches`, `raft_alone_reform`, `raft_abandon`, `raft_memory_shards`, `raft_snapshot_offsets`, `raft_reform_offsets`, `raft_batch_entries`, `raft_cache_batch_entries`, `encrypted_storage` and `storage_refusals`. It also reports three capabilities that gate other finalizes: `fences_every_change`, `start_holders` and `non_voting`. The last two, like `peer_election`, are reports an operator cannot finalize. So is `encryption_root_key`, which a broker started with an encryption root key adds, and which decides where shards of a tenant with an encryption key are placed.
Every feature but `publisher_principal`, `raft_written_commit`, `raft_batch_entries`, `raft_cache_batch_entries`, `encrypted_storage` and `storage_refusals` is the 0.8 baseline: registration answers 409 `below_baseline`, before anything is finalized, for a broker that does not report all of them, since such a broker predates 0.8.
`generation_start`, `majority_ack`, `lease_free_reads` and `fenced_caches` change nothing on a Raft shard. They stay reported and finalizable, and a new cluster finalizes them.
Two more, `joint_fence` and `replica_election`, belonged to the 0.7 replica election, which is gone with the 0.7 replication protocol. No broker reports the capability they need, so the finalize is refused (see
[Retired settings](/release-notes/upgrading-to-0-8/#retired-settings)).

Support turns nothing on. `POST /v1/fleet/features/{feature}/finalize`
(`node.manage:cluster:*`) enables a feature, and answers 409 unless every
live or draining broker supports it. It also answers 409 until the features
it only works alongside are finalized: `majority_ack`
before `generation_start`, `raft_head_trim` before `head_trim`,
`raft_record_headers` before `record_headers`, `raft_atomic_commit` before
`atomic_commit`, `raft_stream_purge` before `head_trim` and `raft_head_trim`,
`lease_free_reads` or `fenced_caches` before both
`generation_start` and `majority_ack`, `joint_fence` before `generation_start`,
`stream_incarnations` and `cache_incarnations`, and `replica_election` before
all of those plus `majority_ack`, `lease_free_reads` and `joint_fence`. With `?dry_run=true` it
changes nothing and answers whether it would be accepted, listing brokers that
lack the feature as `lacking` and features to finalize first as `requires`:

```json
{ "feature": "jump_hash_routing", "dry_run": true, "enabled": false,
  "would_enable": false, "lacking": ["broker-3"], "requires": [],
  "serving_nodes": 3 }
```

Finalizing is one-way: after it, a broker that registers without the feature
is refused with 409 naming it. `felixctl features ls` and
`felixctl features finalize <feature> [--dry-run]` drive the same routes. See
[Upgrades and compatibility](/deployment/upgrades/).

`cluster:*` sits outside the tenant hierarchy and no tenant scope contains it,
so a tenant admin cannot grant themselves cluster access. The tenant comes from
the token's own `tid` claim, not a path segment, and only selects which
signing keys to verify against.

`POST /v1/nodes/{node_id}/drain` marks a broker as leaving: it keeps serving,
and placement moves every shard it leads to brokers that are staying, one
handoff at a time. A shard being moved shows its destination as `successor`
and, once the leader has been told to stop, `"state": "draining"`.

`PATCH /v1/nodes/{node_id}` changes `region`, `labels` or `capacity`, and moves
`lifecycle` between `live` and `draining`. `{"lifecycle": "live"}` cancels a
drain. Nothing observed is patchable: a `down` or `left` broker is revived only
by registering, so a patch cannot claim a silent broker is alive.

`POST /v1/nodes/{node_id}/deregister` marks a broker `left`. Its heartbeats
stop renewing its lease, but what it leads is not handed on until the lease it
already holds has run out: placement treats it as draining until its last
heartbeat is older than the expiry timeout plus the regrant margin.

`DELETE /v1/nodes/{node_id}` removes a broker's record. It needs `node.manage`
on `cluster:*`, and is refused (409) while the broker is `live` or `draining`
or while any shard names it as leader or replica. From metadata level 67 it
is also refused until the node is declared dead
(`POST /v1/nodes/{node_id}/declare-dead`): a disk that could come back may
still hold keyrings a tenant key retire must count. See
[Adding, draining and removing brokers](/deployment/scaling/).

The registration, heartbeat, drain, deregister and patch endpoints require
`node.manage` over the node being changed. A broker's credential is scoped to
`node:{its own id}`, so it cannot act for another broker; an operator holding
`cluster:*` can manage the whole fleet. Registration authorises the identity in
the request body, so a broker cannot claim a name its credential does not
cover.

### Shard moves and placement

Operators use these to steer shard moves; the walk-through is
[Moving shards by hand](/deployment/moving-shards/), and
`felixctl` (`shard moves`, `shard move`, `placement ...`) is a command-line client of these endpoints. Reads
take `node.view:cluster:*`; the rest take `node.manage:cluster:*`.

| Endpoint | What it does |
| --- | --- |
| `GET /v1/shard-moves` | moves and follower replacements in progress, and whether placement is paused |
| `GET /v1/placement/plan` | what the next placement pass would write, without writing it |
| `GET /v1/placement/replication` | each shard's copies on serving brokers (`current_replicas`) against its replication factor (`desired_replicas`), the members whose broker is not serving, the members whose leader has stopped shipping to them (`halted`: `node_id`, `reason`, `generation`, `since_millis`), and the copy being added by a restore; `?under_replicated=true` lists only the shards that are short |
| `POST /v1/shard-moves` | start moving a shard's leadership to a node |
| `DELETE /v1/shard-moves/{tenant_id}/{namespace}/{name}/{shard}` | cancel a shard's move; `?kind=cache` for a cache shard |
| `POST /v1/placement/pause`, `POST /v1/placement/resume` | stop and restart placement's own moves |
| `POST /v1/placement/abandon/{tenant_id}/{namespace}/{name}/{shard}` | give up a stranded durable shard's log and place the shard afresh. **This loses data**: records only the old leader held are gone, acknowledged ones included. 409 `not_stranded` if the leader is serving or a replica can take over. On Raft it starts the next group epoch empty on one copy, whatever the replication factor; 409 `not_declared_dead` until every broker placed in the epoch is declared dead, `abandon_unsupported` until the fleet finalizes `raft_abandon`, `abandon_refused` when the store refuses the write, including until the restore time line is a full gap (2^32) above the last epoch's start: about four and a half minutes after that epoch began when the control-plane clocks agree within about four minutes, longer if its clock ran ahead (see per-shard-raft.md, "Abandoning a lost group") |
| `POST /v1/placement/seal/{tenant_id}/{namespace}/{name}/{shard}` | order the seal that starts a stream shard's switch to the Raft engine. The shard is closed until its leader reports the seal or gives it up. 409 `raft_unavailable` until the fleet has finalized `shard_raft` (no release reports it yet), `not_sealable` for a shard that is not active, is moving, already switched, or led by a node with no copy id among the assignment's members. A second order on a sealed shard seals it again at the next generation and gives up the first. Stream shards only |

```http
POST /v1/shard-moves
Authorization: Bearer <felix-token>
Content-Type: application/json

{ "tenant_id": "t1", "namespace": "ns", "stream": "orders", "shard": 0, "destination": "broker-3" }
```

```json
{ "step": "stage",
  "assignment": { "tenant_id": "t1", "namespace": "ns", "stream": "orders", "shard": 0, "kind": "stream",
                  "leader": "broker-1", "replicas": ["broker-3"], "generation": 12, "state": "active",
                  "successor": "broker-3", "move_started_at_millis": 1790000000000, "move_reason": "operator" } }
```

With `"dry_run": true` in the request the move is decided and answered but
not started, and the response carries `"dry_run": true`. When any broker the
shard may use reports a zone, the response also carries `zones_before` and
`zones_after`: the zones the shard's live copies span now and are expected to
span once the move cuts over, counting a broker without a zone as one of its
own. A move that narrows the spread is started anyway and logged as a
warning; see [Zones](https://github.com/GetFelix/felix/blob/main/docs/control-plane.md#zones).

A start is refused when placement would not make the move: 404
`unknown_shard` or `unknown_node`, or 409 `destination_not_live`,
`already_leader`, `at_capacity`, `already_moving`, `leader_unavailable` or
`move_limit`. A cancel answers `cancel` before the fence and `retake` after
it, when the leader that stopped serves again at a new generation; with no
move in progress it is 409 `not_moving`. A start, a cancel and an abandon on
a shard that switched to Raft are 409 `switched`. On a cluster that runs
durable streams on Raft, a start names another member of the shard's set
leader in one write, answered with step `raft_leader`, and gives a
destination outside the set the leader's seat, answered with step
`raft_replace`; the shard's group then changes its membership. That second
kind is 409 `member_down` while a member is not serving, `set_unsettled`
while the group's target for its current set is not stored,
and `not_a_member` while the destination is still being added. A one-member
group first grows to its leader and the destination; placement drops the old
broker once the destination votes. Moving it back to the old broker before
then is answered with step `raft_move_undone`, and is 409 `member_down` once
the destination votes and is not serving, or `set_unsettled` until the grown
set's copy ids and voters are reported. A write the store refuses as the shard
stands is 409 `conflict`; read the shard and retry. A start on an in-memory stream's
shard releases it to the destination, answered with step `owner_released`:
the owner is named again `draining` with the destination as successor, and
the destination is named owner once the owner reports the shard closed on a
heartbeat. The new owner starts empty.

`GET /v1/shard-moves` lists each move's `step` (`staged`, `fenced`,
`replacing`, `restoring`), `reason` (`drain`, `balance`, `operator`,
`replace`, `restore`), and start time. `GET /v1/placement/plan` lists each shard the next pass would act
on with its `action` (`place`, a move step, `waiting`, `settling` or
`unplaceable`) and the assignment it would write or the reason it cannot.
`settling` is a new shard held back while a young cluster has fewer live
brokers than its replication factor (`FELIX_PLACEMENT_SETTLE_MS`).

### Tenants, namespaces, streams and caches

Every resource endpoint takes a Felix bearer token, and the control plane
checks it first. A tenant that does not exist has no signing keys, so a request
against it answers `401` whatever the token says. A `404` would reveal whether
the tenant exists.

| Endpoint | Requires |
| --- | --- |
| `GET`/`POST /v1/tenants`, `DELETE /v1/tenants/{id}` | `tenant.manage:cluster:*` |
| `/v1/tenants/{t}/namespaces[/{ns}]` | `ns.manage` over `namespace:{t}/{ns}`, from a `t` token |
| `/v1/tenants/{t}/namespaces/{ns}/streams[/{s}]` | `stream.manage` over `stream:{t}/{ns}/{s}`, from a `t` token. A create without a `mount` also takes `stream.create` |
| `/v1/tenants/{t}/namespaces/{ns}/caches[/{c}]` | `cache.manage` over `cache:{t}/{ns}/{c}`, from a `t` token |
| `POST /v1/tenants/{t}/namespaces/{ns}/resources` | `stream.manage` or `stream.create` over every stream (`stream.manage` for a `mount`) and `cache.manage` over every cache, from a `t` token |
| `/v1/{tenants,namespaces,streams,caches}/{snapshot,changes}` | `node.view:cluster:*` |

```http
POST /v1/tenants/t1/namespaces/payments/streams
Authorization: Bearer <felix-token with stream.manage over stream:t1/payments/orders>
Content-Type: application/json

{ "stream": "orders", "kind": "Stream", "shards": 1, "replication_factor": 1,
  "retention": { "max_age_seconds": null, "max_size_bytes": null },
  "consistency": "Leader", "delivery": "AtLeastOnce", "durable": true }
```

Omitted, `consistency` is `"Quorum"` for a durable stream and `"Leader"` for
one with `"durable": false`, which keeps one copy. A publish to a `"Quorum"`
stream is acknowledged only once a majority of the shard's replicas hold it.
`"Quorum"` protects against losing a broker only with a `replication_factor` of
at least 3, and that still defaults to 1. With 2, a shard stops acknowledging
while either broker is down: a `"Leader"` publish is answered for at most about
a second more, and such a record can be lost if the remaining broker stops leading
before the other returns.

`shards` and `replication_factor` must be at least 1 and at most the configured
ceilings (`FELIX_CONTROLPLANE_MAX_SHARDS_PER_STREAM`, default `1024`, and
`FELIX_CONTROLPLANE_MAX_REPLICATION_FACTOR`, default `7`), or the single or
batch create is refused with `400`. Adding new streams past a tenant's
configured stream limit (`FELIX_CONTROLPLANE_MAX_STREAMS_PER_TENANT`, default
`10000`) is refused with `409` (`limit_exceeded`), while idempotent retries of
already-existing streams continue to return `200`.

`retention` bounds a durable stream's logs on every broker that holds one:
`max_size_bytes` per shard log, `max_age_seconds` by the newest record of each
segment. A bound left `null` is the broker's own (`FELIX_DURABLE_RETENTION_BYTES`,
`FELIX_DURABLE_RETENTION_SECONDS`), zero is refused, and a `PATCH` takes effect
without restarting a broker.

A `PATCH` of `consistency` takes effect on each broker once that broker has read
it from the control plane. Acks already in flight keep the old level.

A stream may also name a `region`, such as `"region": "eu-west-1"`, and is
then placed only on brokers in that region or in one the control plane's
`FELIX_REGION_BRIDGES` bridges it to. That variable takes comma-separated
`source>dest` pairs, such as `eu-west-1>us-east-1`, and each pair allows one
direction only. The region is fixed at creation, an empty
one is refused with `400`, and omitting it places the stream anywhere. An
operator move to a broker outside the allowed regions is refused with `409`
and code `region_not_allowed`. A move to a broker registered with
`FELIX_NODE_ROLE=internal` is refused with `409` and code `internal_node`.
A move of a durable stream's or a cache's shard to a broker registered without
durable storage is refused with `409` and code `no_durable_storage`. If the
tenant has an encryption key, a move to a broker without an encryption root key
is refused with `409` and code `no_encryption_root_key`.
`PATCH /v1/nodes/{id}` with `"internal": true|false` sets or clears that role and
needs `node.manage` on `cluster:*`; `labels` edits never change it.

A durable stream may be mounted at an MQTT topic prefix with `"mount":
"plant/"`, so that MQTT devices can publish to it (see [MQTT](/features/mqtt/)).
Omitted, the stream has no mount, and its answers leave the field out. The
prefix is a plain byte prefix that is not empty, is at most 1024 bytes, has no
`+`, `#` or control characters and does not start with `$`; anything else is
`400`. Creating a mounted stream that is not `durable` is `400` too, and a
`PATCH` that mounts one is `409`. A mount can be as long as 1024 bytes, but a
topic under it must still fit the MQTT listener's own topic limits (1024 bytes
and 16 levels by default), so a very long or deep mount leaves little room or
none. A tenant's mounts
may not overlap, in any namespace: a prefix that is, or begins with, another
stream's is `409`, and the message names that stream. A `PATCH` sets a mount
with a string, changes it with another and clears it with `null`; leaving
`mount` out leaves it alone. No records move when a mount changes, and deleting
the stream frees its prefix. Under Raft a mount needs every control-plane
member upgraded to metadata level 24, and is `409` until then.

A stream also records how routing keys map to its shards, fixed at creation.
Omitted, `routing` is `"jump_hash"` (jump consistent hashing, which would move
only about `1/n` of the keys were a stream grown to `n` shards) once the fleet has
finalized `jump_hash_routing`, and `"modulo"` before. `"routing": "modulo"`
always works; `"routing": "jump_hash"` before the finalize is refused with
`409`. Finalizing never changes an existing stream, so no live stream's keys
move. Stream answers and shard assignments omit `routing` when it is
`modulo`.

Once the fleet has finalized `stream_incarnations`, a created stream also
carries an `incarnation`, higher for every creation of the same name. Brokers
keep each incarnation's data apart, so a stream deleted and created again
starts empty. It is left out when 0, which is every stream created before the
finalize, and a request cannot set it. Shard assignments carry the
`incarnation` of the stream they were written for.

Before that finalize, creating a stream under a name that was deleted on the
cluster is refused with `409`, alone or in a batch, because without an
incarnation the new stream would reopen the deleted one's data on the
brokers. The message names the finalize to run first
(`POST /v1/fleet/features/stream_incarnations/finalize`). Caches work the
same way with `cache_incarnations`.

After the finalize, deleting a stream (directly or through its namespace or
tenant) records a tombstone for its name: every incarnation up to the one it
holds is deleted. Tombstones are kept for good. `GET /v1/streams/snapshot`
lists them as `tombstones`, left out while empty:

```json
{ "items": [], "next_seq": 42,
  "tombstones": [
    { "tenant_id": "acme", "namespace": "default", "stream": "orders",
      "incarnation": 1760430000123456 } ] }
```

and a stream's `Deleted` change carries the same value as `deleted_through`.
Brokers delete a stream's data only on one of these.

Caches get the same once the fleet has finalized `cache_incarnations`: a
created cache carries an `incarnation` (left out when 0), cache shard
assignments carry it, and after the finalize a cache delete records a
tombstone, listed by `GET /v1/caches/snapshot` as `tombstones` with a `cache`
field in place of `stream`, and carried on the cache's `Deleted` change as
`deleted_through`.

A cache's `consistency` is `"Quorum"` when omitted. It does not change when a
write is acknowledged: at either level a put, delete or counter add is
acknowledged once the shard's Raft group has committed it, which takes a
majority of the shard's replicas. Gets confirm the leader with a read-index
round.

```http
POST /v1/tenants/t1/namespaces/payments/caches
Content-Type: application/json

{ "cache": "sessions", "display_name": "Sessions", "shards": 4,
  "replication_factor": 3, "consistency": "Quorum" }
```

Creating a stream or cache that already exists with the same configuration
answers `200` with the existing one, so a create is safe to retry. A different
configuration under the same name is `409`. A stream's `routing`, and the
`consistency` of a stream or cache, count only when the request names them, so a
create that leaves them out finds the existing one whatever they are. Before 0.8
an omitted cache `consistency` meant `Leader`; a cache created that way keeps it.

A tenant admin's token already carries the manage actions: exchange expands
`tenant.manage:tenant:t1` to `ns.manage:namespace:t1/*`,
`stream.manage:stream:t1/*/*` and `cache.manage:cache:t1/*/*`. Listings return
only what the caller could manage.

Listings are paged. `limit` is 1 to 10000, default 1000; a response with more
to come carries `next_cursor`, which goes back as `cursor` for the next page.
This applies to tenants, namespaces, streams, caches, `/v1/nodes` and
`/v1/shard-assignments`. The RBAC policy and grouping listings answer with the
full bare array when neither parameter is given, and with
`{ "items": [...], "next_cursor": ... }` when either is.

```http
GET /v1/tenants/t1/namespaces/payments/streams?limit=100&cursor=InMyIg
```

The tenant catalog (which tenants exist) is cluster metadata, so creating,
listing and deleting tenants takes the same kind of operator credential as
managing the fleet. Even a tenant's own admin cannot delete it. Brokers seed
from the feeds with their own credential (`FELIX_NODE_TOKEN`), the same one
that reads the shard-assignment watch. An operator credential comes out of
bootstrap the same way a broker's does: a policy granting the cluster actions
to a role, and an exchange.

A create, update or delete of a tenant, namespace, stream or cache can answer
`503`. Code `unavailable` means no Raft quorum committed the write in time and
it may still land, so a retried create can answer `409` and a retried delete
`404`.

Deleting a durable stream or a cache, or the namespace or tenant holding one,
answers `204` only once a majority of every voter set of its Raft groups has
stopped its member, so the old groups can no longer acknowledge a write. A
target replaced before the control plane reached metadata level 57 is not
counted; a new control plane reaches that level within seconds of forming. A
broker declared dead counts as stopped; one whose node record was deleted
does not, so deleting the record of a node a fence waits on answers `409`
until the node is declared dead.
Brokers report that on their heartbeats. If that takes longer than 20 seconds
the delete answers `503` `deleting`: the stream or cache is gone, but a create of the
same name answers `503` `deleting` until the fence completes, and retrying the
delete waits on the same fence rather than answering `404`. A stream or cache create answers `503` `not_ready` under Raft until the
group has recorded its identity, which takes a few seconds after it forms. It
also answers `503` until every member has answered the version probe and at
least one is below 32 (a group mid-upgrade).

A Raft member that is catching up after a restart answers reads,
`GET /v1/cluster/identity` and stream and cache creates with `503`
`unavailable` and a message saying so, until a leader has committed the end of
its log. Retry, or ask another member.

#### Creating several at once

`POST /v1/tenants/{t}/namespaces/{ns}/resources` creates up to 256 streams and
caches in one namespace, all of them or none. Each item has the body its own
create endpoint takes.

```http
POST /v1/tenants/t1/namespaces/room-42/resources
Content-Type: application/json

{ "streams": [ { "stream": "chat", "kind": "Stream", "shards": 1,
                 "retention": { "max_age_seconds": null, "max_size_bytes": null },
                 "consistency": "Leader", "delivery": "AtLeastOnce", "durable": true } ],
  "caches":  [ { "cache": "cursors", "display_name": "Cursors" },
               { "cache": "board", "display_name": "Board" } ] }
```

| Answer | When | Created |
| --- | --- | --- |
| `201` | at least one item was new | the new items |
| `200` | every item already existed as asked | nothing |
| `400` | empty, over 256 items, an invalid item, or a name given twice | nothing |
| `403` | the token lacks the manage action over any one item | nothing |
| `404` | the tenant or namespace does not exist | nothing |
| `409` | an item exists with a different configuration (the message names it), `jump_hash` routing before the finalize, or a `mount` that overlaps another stream's | nothing |
| `503` | `upgrade_in_progress`: a Raft member has not been upgraded yet | nothing |
| `503` | `unavailable`: no quorum committed the write in time; it may still land | unknown |
| `503` | `not_ready`: the Raft group has not recorded its identity yet; retry | nothing |

A success lists every item in request order with `"status": "created"` or
`"unchanged"`, so a caller that failed part-way can send the same batch again.
The control plane checks permission for every item before reading anything.
The new items go into one Raft log entry, so a concurrent
create of the same name cannot leave part of a batch behind. See
[Creating streams and caches together](https://github.com/GetFelix/felix/blob/main/docs/control-plane.md#creating-streams-and-caches-together)
for the details.

### Internal Bootstrap API (Day-0)

Use it once per tenant to seed auth before any admin tokens exist. It is off by default, and when enabled it binds to a separate internal address; the listener can additionally require mTLS (see [Security](/security/authentication/#bootstrap-mode-day-0)).

```http
POST /internal/bootstrap/tenants/{tenant_id}/initialize
X-Felix-Bootstrap-Token: <secret>
Content-Type: application/json

{
  "display_name": "Tenant One",
  "idp_issuers": [...],
  "initial_admin_principals": ["<principal id>"]
}
```

Initialization is atomic and exactly-once per tenant, across every
control-plane instance: exactly one concurrent call wins and returns `200`
with the tenant's signing-key id; every other returns
`409 already_initialized`. A failed call leaves the tenant retryable, because the
bootstrapped flag only commits together with a complete seed.

| Status | Meaning |
| --- | --- |
| `200` | This call performed the initialization; the response carries `kid` and the tenant JWKS URL |
| `400` | Validation failed (empty display name, no admin principals, blank issuer) |
| `401` | Missing or wrong `X-Felix-Bootstrap-Token` |
| `404` | Bootstrap is not enabled on this control plane |
| `409` | The tenant is already initialized, by an earlier call or a concurrent one that won |

### GET /v1/tenants/{tenant_id}/.well-known/jwks.json

Fetch the tenant's public signing keys (JWKS). Brokers use them to verify Felix tokens.

**Response**:

```json
{
  "keys": [
    {
      "kty": "OKP",
      "kid": "k1",
      "alg": "EdDSA",
      "use": "sig",
      "crv": "Ed25519",
      "x": "..."
    }
  ]
}
```

### Other endpoints

The endpoints not covered above:

| Endpoint | What it does | Requires |
| --- | --- | --- |
| `PATCH /v1/tenants/{t}/namespaces/{ns}/streams/{s}` | change `retention`, `consistency`, `delivery`, `durable` or `mount`; every field is optional | `stream.manage` |
| `PATCH /v1/tenants/{t}/namespaces/{ns}/caches/{c}` | change `display_name` | `cache.manage` |
| `POST /v1/nodes` | register a broker; the answer carries the heartbeat interval, the expiry timeout and the enabled fleet features. A broker that rotated its storage id sends the old one as `replaced_storage_id`. From metadata level 67 a registration is refused (409) when its storage id, or the one it replaced, was declared dead under any node id, and it clears the node's tenant key census | `node.manage` over the node |
| `POST /v1/nodes/{node_id}/heartbeat` | renew a broker's liveness; the body is `{"incarnation": n}` from its last registration, plus `"placement_incarnation"`, the restore incarnation it has acknowledged, once a Raft data root is open, and `"registered_at_millis"` from its registration; the answer carries the control plane's `placement_incarnation` once a restore has raised it, and `"register_again": true` when the beat came from above the node record's incarnation with the record's `registered_at_millis` and the node is live, as after a restore of an older backup. The broker then registers again without giving up its lease. The answer also lists `stream_fences` and `cache_fences`, deleted incarnations whose delete waits on this broker, and the next beat's `stopped_streams` and `stopped_caches` name those it holds no member of and has recorded deleted on disk. A beat may carry `released_shards`, the in-memory stream shards released from this broker that it has closed, each as `tenant_id`, `namespace`, `stream`, `shard` and the release's `generation`; from the node's current process, the control plane then names each one's successor owner. A shard the broker closed when it moved its in-memory shards onto memory groups is listed the same way at the generation it served, and the control plane names the broker owner again at the next generation | `node.manage` over the node |
| `POST /v1/nodes/{node_id}/raft-copy-id` | a broker reports the Raft copy id it holds for a shard on Raft. Once every broker in the set has one, the control plane writes the shard's target from them. The body carries `key`, `copy_id`, the `incarnation` and `registered_at_millis` from the reporting process's registration, and `shard_incarnation`, the stream incarnation of the copy's group. The time is there because a node deleted and registered again starts at incarnation 0 again. With `shard_incarnation` (metadata version 41) a shard that started on Raft takes ids too; without it, only one that switched from the hybrid. From metadata version 47 the body may also carry `group_epoch`, the group epoch the copy runs (left out while 0). Answers `changed`, false when the id was already held; 409 for a shard not on Raft, a `shard_incarnation` other than the shard's, a broker outside the set, a report from an earlier process of the node, a `group_epoch` other than the shard's, a target while some registered broker has not acknowledged the placement incarnation, or a member below metadata version 36 | `node.manage` over the node |
| `POST /v1/nodes/{node_id}/raft-floors` | a broker reports the committed log id of each Raft group it leads, once a second in one batch. Each entry in `floors` carries `key`, the stream `incarnation`, the reform `epoch` (left out while 0), and the commit's `index` and `term`. It sets the shard's exact last committed log id for the current epoch when higher, and raises its `offset_floor`, the highest committed index of any epoch, which never drops. An entry the control plane cannot use (a missing or hybrid shard, another incarnation or epoch, a higher index at a lower term) is skipped and the rest still apply. Answers `raised`, how many floors moved; 400 for more than 1024 entries; 409 for the whole batch when a member is below metadata version 38 | `node.manage` over the node |
| `POST /v1/nodes/{node_id}/declare-dead` | an operator declares a broker's data directory gone for good. The control plane cannot check that the broker stopped (Down means only that heartbeats stopped), so the operator must first stop the process or fence the host and lose the disk. Records the node with its registered `storage_id`, kept for good; a registration under that storage id, or with none from that node, is refused from then on. A node that reported no storage id is recorded with an empty one from metadata level 67, and 409 below it. Answers the record; 404 for an unknown node; 409 while the node is live or draining, or when a member is below metadata version 42 | `node.manage` on `cluster:*` |
| `GET /v1/fleet/declared-dead` | every data directory declared dead, as `node_id` and `storage_id` | `node.view` on `cluster:*` |
| `PUT /v1/nodes/{node_id}/tenant-key-census` | a broker reports how many keyrings it holds under each tenant key version it finds, the current one included (the control plane ignores the entry for the current version). The body carries `incarnation`, `registered_at_millis` and `storage_id` from the reporting process's registration, `keys_seq` (the `seq` of the `GET /v1/encryption-keys` answer it counted against), `complete`, `older` (`kid`, `keyrings`, `offloaded` per version), `unsure_tenants`, and `behind` (`tenant`, `seq`) for a tenant counted against an older answer. Kept until the node registers again, is deleted, or an import clears it. 204 when held; 400 for a malformed `storage_id`; 404 for an unknown node; 409 with code `census_refused` for another registration or storage id, a `seq` above the store's or from before the last import, or a member below metadata version 67 | `node.manage` over the node |
| `POST /v1/raft/reform/plans` | an operator starts a read-only re-form plan (`{"scope": "cluster"}` or `{"scope": {"node": "<id>"}}`) for the Raft stream shards in scope ("Re-forming a group" in `docs/per-shard-raft.md`). Answers `plan_id` at once; brokers are surveyed in the background. Writes nothing. With `restore` (`{"point": name, "taken_at_millis": t, "shards": [{"key": ..., "incarnation": i, "end": offset}], "offset_gap": n, "accept_short_gap": bool}`, what `felixctl raft reform plan --restore-point` sends), each shard re-forms from that backup point: a shard the point does not name, names at another incarnation, or whose base does not end at `end` is `blocked`, and the next epoch's first index is at least `end` and at least 2^14 times the control plane's clock at plan creation in Unix milliseconds plus `offset_gap` (default 2^40); the plan shows that time as `planned_at_millis`, and `taken_at_millis` is only shown. A shard whose time line plus gap is not far enough above its floor and every earlier epoch's first index is `blocked` until it is (see "A restore from a backup point is a re-form" in `docs/per-shard-raft.md`). 400 for an `offset_gap` above 2^40, or below 2^32 without `accept_short_gap`. The plan is held by the metadata Raft leader for its term; 409 when that leader runs a version without plans | `node.manage` on `cluster:*` |
| `GET /v1/raft/reform/plans/{plan_id}` | reads a plan: its `state` (`surveying`, then `done`) and per shard `state` (`surveying`, `reform`, `blocked` or `left_alone`), `reason`, `round`, `waiting_on`, and for `reform` the `plan`: source copy, base, first index, voters, learners, `marked`, `cut_by_vote`, `needs_accept_loss` and `dropped`. 404 for an unknown plan, also after a leader change: plan again | `node.manage` on `cluster:*` |
| `POST /v1/raft/reform/plans/{plan_id}/apply` | an operator applies a plan they read (`{"accept_loss": [<shard key>, ...]}`): each shard marked `reform` is stopped on every broker, planned again from the stopped copies, and written as its next epoch only if that plan equals the one read ("Applying a plan" in `docs/per-shard-raft.md`). A shard whose plan may lose acknowledged records is skipped unless its key is in `accept_loss`. A plan made before another plan whose epoch write for the shard went through ends `stale`: its first index would be lower. Answers `applying`, the number of shards that started; progress is each shard's `apply` in `GET /v1/raft/reform/plans/{plan_id}` (`stopping`, `writing`, `starting`, then `started`, `skipped`, `stale`, `changed`, `left_alone` or `failed`). 409 for an unknown or still-surveying plan. Also 409, with no copy stopped, while a control-plane member has not answered with its metadata version. A shard that needs a new Raft target ends `failed`, with no copy stopped, while a registered broker has not acknowledged the placement incarnation or a member is below metadata version 64 | `node.manage` on `cluster:*` |
| `GET /v1/nodes/{node_id}/reform/surveys` | a broker reads the surveys its node is asked to answer: plan id, round, shard, incarnation, epoch and the probe indexes | `node.manage` over the node |
| `POST /v1/nodes/{node_id}/reform/reports` | a broker answers surveys (`{"reports": [{"plan_id": ..., "round": n, "key": ..., "report": ..., "features": [...]}]}`), at most 1024. `features` lists the fleet features the answering build reports; a plan uses offset bounds only when every asked broker's answer has `raft_reform_offsets`, and an answer without the field has none. An answer counts only for the current round of its plan and only from a broker that round asked; the rest are counted as `ignored`. Answers `accepted` and `ignored` | `node.manage` over the node |
| `POST /v1/nodes/{node_id}/reform/alone` | a broker that holds the only copy of a replication factor 1 group asks for its next epoch (`{"key": <shard key>, "start": <plan>}`, the plan naming this broker alone in `voters` and `starts` with no `dead`). The epoch is written only if the group is alone on the broker: replication factor 1, only this broker placed, seeded and ordered, no set change or move in flight, the broker not declared dead, and the shard still at the plan's incarnation and epoch ("A standalone broker re-forms itself" in `docs/per-shard-raft.md`). Answers the shard as written, and the same shard for a request already written; 404 for an unknown shard; 409 otherwise, and below metadata version 55. Needs the fleet feature `raft_alone_reform` finalized before a broker sends it | | `node.manage` over the node, which the node's own credential holds, or over `cluster:*` |
| `POST /v1/nodes/{node_id}/seal-report` | a seal leader reports its shard's seal: the base and the copies that hold it. Answers `accepted`, true for the one report recorded for the seal; 409 `not_sealer` from any other broker | `node.manage` over the node |
| `POST /v1/nodes/{node_id}/seal-give-up` | a seal leader gives up a seal it cannot finish, and the shard opens again at the next generation. Answers `given_up`, false when a report was already recorded or the shard moved on | `node.manage` over the node |
| `GET /v1/shard-assignments` | list shard assignments, paged | `node.view:cluster:*` |
| `GET /v1/shard-assignments/{snapshot,changes}` | the assignment feed brokers follow. A Raft shard's `target` is left out, and the item carries `targets_withheld: true`, while some registered broker has not acknowledged the placement incarnation or a restore landed during the read; the field is absent otherwise | `node.view:cluster:*` |
| `GET /v1/regions`, `GET /v1/regions/{region_id}` | the region this control plane serves (`FELIX_REGION_ID`, default `local`) | none |
| `GET /v1/cluster/identity` | the cluster's identity, recorded once when the metadata group forms: `{"group_id": "...", "shard_engine": "raft"}`, plus `"adopts_existing": true` when the group recorded it over streams or caches it already held (an in-place upgrade), so brokers with older data adopt the group. 503 `identity_pending` under Raft until the group has recorded it, and 503 `unavailable` from a member catching up after a restart, so a broker retries. The in-memory backend has no group and leaves `group_id` out | `node.view:cluster:*` |
| `GET /v1/system/info` | region, API version and feature flags | none |
| `GET /v1/system/live` | 200 while the process runs | none |
| `GET /v1/system/ready`, `GET /v1/system/health` | 200 when the instance can serve metadata, 503 `not_ready` otherwise | none |
| `GET /v1/openapi.json` | the OpenAPI document | none |
| `GET /api` | the API reference page, only when `FELIX_CONTROLPLANE_API_UI=scalar` ([details](#viewing-the-api-document)) | none |

Errors share one body: `{"code": "...", "message": "...", "request_id": ...}`.

## Storage backends

The control plane keeps its metadata in one of two backends, chosen with
`FELIX_CONTROLPLANE_STORAGE_BACKEND`. The API is the same on both.

- `memory` is the default when no Raft variables are set. It keeps everything
  in the process and loses it on restart, so it is for tests and local runs.
- `raft` keeps the metadata in an openraft group embedded in the instances
  (`FELIX_RAFT_NODE_ID`, `FELIX_RAFT_DATA_DIR`, `FELIX_RAFT_PEERS`). Writes go
  through the Raft leader, and a follower forwards the writes it receives. The
  group survives losing a minority of its members without losing an
  acknowledged write, and there is no external database. See
  [Metadata Raft](/architecture/metadata-raft/).

```mermaid
graph TB
    subgraph CP["Control plane instances"]
        CP1["controlplane-0"]
        CP2["controlplane-1"]
        CP3["controlplane-2"]
    end
    Store[("The Raft group<br/>the instances form")]
    Brokers["Brokers"]
    Operators["Operators<br/>(felixctl, curl)"]

    CP1 --> Store
    CP2 --> Store
    CP3 --> Store
    Brokers -->|register, heartbeat, poll feeds| CP
    Operators -->|REST| CP
```

Stream payloads and cache entries are not control-plane data. Brokers keep
them in their own logs and replicate them between themselves.

## How brokers follow the metadata

A broker registers with `POST /v1/nodes` at startup, then heartbeats every
`FELIX_NODE_HEARTBEAT_INTERVAL_MS` (5 s by default). A broker silent for
`FELIX_NODE_EXPIRY_TIMEOUT_MS` (15 s by default) is marked `down`, and must
register again when its next heartbeat answer says so.

Metadata reaches brokers through snapshot and changes feeds, one pair per
resource: tenants, namespaces, streams, caches and shard assignments. Each
change carries a `seq`, an `op` (`created`, `updated` or `deleted`), the key,
and the resource as it now stands:

```http
GET /v1/streams/changes?since=41
Authorization: Bearer <FELIX_NODE_TOKEN>
```

```json
{ "items": [ { "seq": 42, "op": "created",
               "key": { "tenant_id": "t1", "namespace": "payments", "stream": "orders" },
               "stream": { "tenant_id": "t1", "namespace": "payments", "stream": "orders", "...": "..." } } ],
  "next_seq": 43 }
```

Every snapshot and change-feed page (tenants, namespaces, streams, caches)
also carries the metadata group's `group_id` once it is recorded, so a broker
can tell it has reached a different group than the one it kept data from. It is left out where there is none, which is
the in-memory backend and a Raft group that has not recorded it yet.

Snapshot and change-feed pages for streams, caches and shard assignments also
carry `encrypting_tenants`, the tenants of the page's items that have an
encryption key, so a broker refuses to open their shards until it holds the
key. It is left out while empty. `encrypting_tenants_seq` beside it is the key
counter at that read, as `seq` in `GET /v1/encryption-keys`: an answer there at
the same count or later that does not list one of these tenants was read after
the tenant was deleted. It is left out before metadata level 67.

A broker loads each snapshot once, then asks for changes from the snapshot's
`next_seq`. The snapshot's items and `next_seq` are read at one point, so the
two together describe every committed change exactly once. A page holds at
most `FELIX_CONTROLPLANE_CHANGES_LIMIT` changes (1000 by default); a full
page's `next_seq` is the seq after its last change, and the broker keeps
asking from `next_seq` until a page comes back empty. It polls the tenant,
namespace, stream and cache feeds every `FELIX_CONTROLPLANE_SYNC_INTERVAL_MS`
(2 s by default), so a new stream can take that long to reach every broker. The shard-assignment feed is a long poll:
`wait_ms` (at most 25000) holds the request open until a change lands, so a
leadership change reaches brokers without waiting for the next poll.

The control plane is not on the data path, so publishes and subscriptions
never wait on it. A broker that can't reach it keeps the metadata it last saw,
and gets new streams and placement changes once it can reach the control plane
again.

## Consistency

A write is acknowledged once the backend has it: a majority of the Raft group
has committed it. On Raft, the instance that receives a read answers it, so a
follower can be a moment behind the leader.
Brokers see changes later still, by up to the poll interval above.

The [audit log](/security/audit-log/) records every request that changes
something, bootstrap included, and every request refused for its credential.
Refusals over the rate limit are only counted.
The reports brokers send every few seconds are recorded only when refused.

## Running it well

Run an odd number of instances (3 or 5) so the group keeps a majority through
a failure, give them persistent volumes, and keep them off the broker nodes so
data-plane load can't starve consensus. The workload is metadata only and
light. Disruption budgets and failover drills are in
[Control-plane HA](/deployment/control-plane-ha/).

## Viewing the API document

The OpenAPI document is always at `/v1/openapi.json`. To read it as a browsable
reference, either turn on the built-in page or point an external viewer at the
file.

### The built-in page

Set `FELIX_CONTROLPLANE_API_UI=scalar` and restart. The control plane then
serves an [API reference page](https://github.com/scalar/scalar) at `/api`:

```bash
FELIX_CONTROLPLANE_API_UI=scalar felix-controlplane
# open http://localhost:8443/api
```

Use `FELIX_CONTROLPLANE_API_UI_PATH` to serve it somewhere else. The value must
be a plain path such as `/reference`, with no trailing slash, and it cannot be
under `/v1`. In the
config file the keys are `api_ui` and `api_ui_path`. The default is `off`, and
an unknown value stops startup rather than quietly leaving the page off.

Before you turn it on:

- The browser needs internet access to the CDN. The page is a short HTML
  file that loads one script from `cdn.jsdelivr.net`. It does not work offline
  or in an air-gapped network; use an external viewer there.
- The script is pinned. The page names an exact Scalar version and a
  Subresource Integrity hash, so the browser refuses a script that differs.
  Upgrading Felix is what changes the version.
- A Content-Security-Policy limits the page. Scripts may only come from the
  pinned URL, and the page may only make requests to the control plane itself,
  so "Try it" cannot reach any other host. The page and the API share an origin,
  which is why no CORS headers are needed.
- The page needs no sign-in, like `/v1/openapi.json`. It holds no cluster
  data. To use "Try it" on a route that needs a token, add an
  `Authorization: Bearer <token>` header in the request builder; the request
  goes from your browser to the control plane.

### An external viewer

Any OpenAPI viewer can read the document. The control plane sends no CORS
headers, so give the viewer the file rather than the URL:

```bash
curl -s http://localhost:8443/v1/openapi.json -o openapi.json
docker run --rm -p 8081:8080 -e SWAGGER_JSON=/spec/openapi.json \
  -v "$PWD/openapi.json:/spec/openapi.json:ro" swaggerapi/swagger-ui
```

Then open `http://localhost:8081`. Podman works the same with `podman` in place
of `docker`.
