---
title: Upgrading to 0.8
description: There is no upgrade from 0.7 to 0.8. How to move to 0.8 by starting a new cluster, and what 0.8 does when it finds 0.7 data.
---

There is no upgrade from 0.7 to 0.8. In 0.8 every durable shard is a Raft
group. 0.7 used a different replication protocol, and 0.8 cannot read what it
wrote. Neither the brokers' data nor the control plane's metadata carries over,
there is no in-place switch, and there is no conversion tool
([#2234](https://github.com/GetFelix/felix/issues/2234) is not planned for
0.8). You move to 0.8 by starting a new cluster on empty data directories.

[Upgrades and compatibility](/deployment/upgrades/) has the rules for
upgrades within 0.8.

## Before you stop 0.7

Everything the control plane holds starts over: tenants, namespaces, streams,
caches, RBAC policies, consumer checkpoints, signing keys and shard
assignments. Every token issued by 0.7 stops working. Write down what you
will recreate while 0.7 is still running:

Apart from `tenant ls`, each of these commands covers one tenant or one
namespace. Run `namespace ls` and the two `rbac` commands for every tenant, and
`stream ls` and `cache ls` for every namespace of every tenant, with a
control-plane token minted for that tenant (a token exchange with
`"audience": "felix-controlplane"`), in `FELIX_CONTROLPLANE_TOKEN`, and the
control plane's address in `FELIX_CONTROLPLANE_URL`:

```bash
felixctl tenant ls --json > tenants.json

# For each tenant:
felixctl namespace ls --tenant acme --json > acme-namespaces.json
felixctl rbac policy ls --tenant acme --json > acme-policies.json
felixctl rbac grouping ls --tenant acme --json > acme-groupings.json

# For each namespace of each tenant:
felixctl stream ls --tenant acme -n payments --json > acme-payments-streams.json
felixctl cache ls --tenant acme -n payments --json > acme-payments-caches.json
```

There is no command that lists a tenant's identity provider issuers, so take
those from your own configuration.

Records do not carry over either. If you need some of them in 0.8, read them
from the 0.7 cluster with a client before you stop it, and publish them to
the 0.8 cluster once its streams exist. Felix has no tool that does this for
you.

A 0.8 `felixctl` sends no consistency unless you pass `--consistency`. Against a
0.7.3 control plane, `stream create` without the flag is refused, and a cache
created without it is `Leader`.

Keep the old data directories if you may want to go back to 0.7.

## Moving to 0.8

On Kubernetes, write a new values file before you start. The 0.8 chart refuses
the values of a 0.7.3 release, so `helm upgrade --reuse-values` fails. The
Postgres backend is gone, and the control plane now defaults to a Raft group of
three, which needs a peer token Secret. If you ran 0.7 with the `raft` backend,
delete the `<prefix>-controlplane-raft-formed` ConfigMap along with the old
volumes, or install into a new namespace. The prefix is the release name if it
contains `felix`, and `<release>-felix` otherwise. See
[Kubernetes](/deployment/kubernetes/).

1. Stop every client, broker and control-plane member.
2. Move each old data directory aside, or give each process a new volume.
   For a broker that is `FELIX_DURABLE_STORAGE_DIR`, and for a control-plane
   member `FELIX_RAFT_DATA_DIR`.

   ```bash
   mv /var/lib/felix/broker /var/lib/felix/broker-0.7
   mv /var/lib/felix/controlplane /var/lib/felix/controlplane-0.7
   ```

3. Remove retired variables from your configuration (see
   [Retired settings](#retired-settings)). Some have to go now, because 0.8
   refuses to start with them set:
   [`FELIX_DURABLE_OFFLOAD_DIR`](#felix_durable_offload_dir-is-refused),
   `FELIX_SHARD_ENGINE=hybrid`, `FELIX_CONTROLPLANE_POSTGRES_URL` and
   `FELIX_CONTROLPLANE_STORAGE_BACKEND=postgres`.
4. Start every control-plane member on 0.8 with an empty
   `FELIX_RAFT_DATA_DIR` and `FELIX_RAFT_INITIAL_CLUSTER_STATE=new`, as for a
   new cluster, with
   [bootstrap mode](/security/authentication/#bootstrap-mode-day-0) enabled.
5. Initialize an operator tenant and mint a new credential for each broker
   (the
   [Kubernetes day 0](/deployment/kubernetes/#2-day-0-an-operator-tenant-and-the-broker-credential)
   steps show the policies and the token exchange). A broker's token has to be
   exchanged with `"audience": "felix-controlplane"`. Replace the brokers' old
   token files.
   Every 0.7 token is refused, and a broker holding one keeps asking the
   control plane for its identity and never starts serving.
6. Start every broker on 0.8 with an empty `FELIX_DURABLE_STORAGE_DIR` and its
   new credential.
7. While bootstrap mode is still on, initialize each of your other tenants with
   its identity provider, its admins and the RBAC rules you saved. Do not use
   `felixctl tenant create` here: a tenant made that way has no issuer or
   policies, so no token for it can be had, and only a token minted for a
   tenant can manage it.

   First compute the principal id of each admin and user you name. It is the
   SHA-256 of the `iss` and `sub` claims in their identity provider token:

   ```bash
   printf '%s|%s' "$ISSUER" "$SUBJECT" | sha256sum | cut -d' ' -f1
   ```

   `$FELIX_BOOTSTRAP_TOKEN` is the bootstrap token you started the control
   plane with.

   ```bash
   curl -sS -X POST http://127.0.0.1:9095/internal/bootstrap/tenants/acme/initialize \
     -H "X-Felix-Bootstrap-Token: $FELIX_BOOTSTRAP_TOKEN" \
     -H 'Content-Type: application/json' -d '{
       "display_name": "Acme Corp",
       "idp_issuers": [ { "issuer": "https://login.example.com/",
                          "audiences": ["api://felix-controlplane"],
                          "claim_mappings": { "subject_claim": "sub", "groups_claim": "groups" } } ],
       "initial_admin_principals": ["<ADMIN_PRINCIPAL_ID>"],
       "policies": [
         { "subject": "role:reader", "object": "stream:acme/payments/*", "action": "stream.subscribe" }
       ],
       "groupings": [ { "user": "<READER_PRINCIPAL_ID>", "role": "role:reader" } ]
     }'
   ```

8. For each tenant,
   [exchange](/security/authentication/#token-exchange-oidc--felix) an admin's
   identity provider token, here in `$OIDC_TOKEN`, for a Felix token, and create
   the tenant's namespaces, streams and caches with it. Use your control plane's
   own address. On Kubernetes, port-forward it and use `http://127.0.0.1:8443`:

   ```bash
   export FELIX_CONTROLPLANE_URL=http://felix-controlplane:8443
   export FELIX_CONTROLPLANE_TOKEN=$(curl -sS -X POST \
     "$FELIX_CONTROLPLANE_URL/v1/tenants/acme/token/exchange" \
     -H "Authorization: Bearer $OIDC_TOKEN" \
     -H 'Content-Type: application/json' \
     -d '{"audience": "felix-controlplane"}' | jq -er .felix_token)
   felixctl namespace create payments --tenant acme
   felixctl stream create orders --tenant acme -n payments --shards 4 --replication 3 --consistency quorum
   ```

9. Turn bootstrap mode off.
10. Upgrade every client to 0.8, and issue new client tokens. A 0.8 broker
    refuses a 0.7 client with `below_baseline`, and a 0.8 client refuses a 0.7
    broker. See [Client connections](#client-connections) if many clients share
    an address.
11. Publish any records you kept from 0.7.

To go back, stop everything and start 0.7 on the directories you moved aside.
Do not start 0.7 on a directory 0.8 wrote.

## What 0.8 does with a 0.7 data directory

If you skip the wipe, 0.8 refuses to start rather than serve or remove 0.7
data.

**A broker** with durable storage checks its data directory before it opens
anything. It looks for a shard directory that holds a log but no Raft copy
file, in `FELIX_DURABLE_STORAGE_DIR` and in its `caches`, `counters`,
`groups` and `dead-letters` directories. That is what 0.7 left for every
durable stream and cache shard that held data. If it finds one, it refuses
to start, whether it runs alone or in a cluster, and changes nothing:

```text
<dir> holds data the hybrid engine wrote, and this broker runs its shards on
Raft, which cannot open it and 0.8 does not migrate it. Point
FELIX_DURABLE_STORAGE_DIR at an empty directory
```

A 0.7 directory with no log in it passes that check. A broker that has a
`FELIX_NODE_TOKEN` then compares the directory with the control plane's
metadata group. The directory holds files but records no group, and a new 0.8
control plane recorded its group on an empty catalog, so the broker refuses to
start with "the data directory holds data but records no control-plane
metadata group" (see
[A recreated control plane](/deployment/upgrades/#a-recreated-control-plane)).
Without a node token that check is skipped with a warning, and a broker that
goes on to open its storage removes the 0.7 files `copy-trust` and
`copy-trust-kept` from the directory without reading them.

**A control-plane member** whose `FELIX_RAFT_DATA_DIR` holds 0.7's
`raft.redb` refuses to start and changes nothing:

```text
<dir>/raft.redb holds a control-plane store from Felix 0.7 or earlier, which
this build cannot read. Nothing was changed. ...
```

In every case the fix is the same: start on an empty directory.

## Retired settings

These belonged to the 0.7 replication protocol. A 0.8 broker or control plane
that finds one set warns at start, by name, that nothing reads it, and it has
no effect.
None of them stops the process, except `FELIX_SHARD_ENGINE` and
`FELIX_DURABLE_OFFLOAD_DIR` as below.

- `FELIX_INTERNAL_ELECTION`, `FELIX_INTERNAL_FENCE`, `FELIX_UNIFIED_FENCE`
- `FELIX_QUORUM_READS`: every `Quorum` read on Raft confirms leadership with a
  read-index round, so `lease` only kept a broker from reporting
  `lease_free_reads`, which the 0.8 baseline now requires
- `FELIX_ELECTION_DEFER_FOR_MS`, `FELIX_LEADER_SUSPECT_AFTER_MS`,
  `FELIX_SHARD_SUSPECT_AFTER_MS`
- `FELIX_SHARD_ELECTION_HOLD_MS`, `FELIX_SHARD_FENCE_TIMEOUT_MS`,
  `FELIX_SHARD_PENDING_SET_TIMEOUT_MS`, `FELIX_SHARD_STUCK_LEADER_MS`,
  `FELIX_SHARD_MOVE_FENCE_MAX_LAG_RECORDS`
- `FELIX_REPLICATION_REBUILD_BYTES_PER_SEC`,
  `FELIX_REPLICATION_REBUILD_MAX_CONCURRENT`
- `FELIX_SHARD_MOVES_MAX_CONCURRENT`, `FELIX_SHARD_MOVES_MAX_PER_NODE`,
  `FELIX_SHARD_MOVE_BYTES_PER_SEC`, `FELIX_SHARD_MOVE_TIMEOUT_MS`,
  `FELIX_SHARD_RESTORE_STALL_MS`

`FELIX_SHARD_ENGINE` is retired too. Unset or `raft`, the process starts.
`hybrid` is refused at start by both the broker and the control plane:

```text
FELIX_SHARD_ENGINE=hybrid is refused: the hybrid shard engine was removed and
shards run only on Raft; leave FELIX_SHARD_ENGINE unset
```

Any other value is refused as well. See
[the `FELIX_SHARD_ENGINE` row](/reference/environment-variables/).

### `FELIX_DURABLE_OFFLOAD_DIR` is refused

0.7 copied sealed segments to this directory before retention deleted them. A
Raft shard cannot offload yet, and ignoring the setting would let retention
delete the only copy of each segment, so a 0.8 broker with it set does not
start. Unset it, and set retention for the history you need, or none, on the
broker's own disk. Offload on Raft is tracked in
[#2285](https://github.com/GetFelix/felix/issues/2285).

0.8 leaves the copies 0.7 made alone. It does not read, record or delete them,
also when you delete a stream of the same name. 0.7 could not read them back
either. Each object is a whole 0.7 segment, byte for byte, under
`<node id>/<shard directory>/`. The `offload.manifest` files in the 0.7 data
directory you moved aside say which offsets each one holds, so keep that
directory for as long as you keep the copies. If you go back to 0.7 on it, with
the variable set again, 0.7 carries on from those manifests.

## Client connections

A 0.7.3 client held one connection to each broker it used. A 0.8 client that
publishes to many shards or streams opens up to one per listener of the broker
(`FELIX_QUIC_LISTENERS`), so four on a broker with four listeners. A standalone
broker has four by default from 8 CPUs and two from 4. The Helm chart sets one,
and there nothing changes. A client that only subscribes keeps one connection.

A broker takes 512 connections from one source address
(`FELIX_MAX_CONNECTIONS_PER_IP`). With four listeners, 128 publishing clients
behind one NAT gateway use all of them, and the broker refuses the next
connection. If you have more, raise the limit on the brokers, or set
`cluster_conn_pool` to `1` in the clients to keep one connection each.

## Publishing right after a stream is created

A client asks the broker how many shards a stream has before it sends keyed
publishes to it. If the broker does not know the stream yet, the client asks
again every 200 ms while it publishes. Until it has the answer, the broker does
not write its keyed publishes to a stream of several shards:

- With an ack, the publish is refused with `stale_width`. `Client` retries it. With
  a plain `Connection`, publish it again.
- With `AckMode::None`, the publish is dropped and the client is not told. Use an
  ack for the first publishes to a new stream if you cannot lose them.

## The first offset of a stream

The first record of a new durable stream is no longer at offset 0. The shard's Raft
group writes entries of its own to the same log, so the first record usually gets
offset 2. Offsets are not always consecutive either: some hold no record, for example
after a shard is re-formed following lost data. Code that expects record number *n* at
offset *n* needs a change:

- To read everything, start from `earliest`.
- To find your place again, store the offset of the last record you handled. Do not
  count records.
- To detect a lost record, subtract `skipped_before` first, as in
  [Resilient clients](/clients/resilient-clients/#reading-without-losing-your-place).

## Retention on streams with atomic commits

0.7 deleted old records of a stream written with `commit` once they passed its
retention bounds. 0.8 keeps them all, so that no committed state is lost, and the
stream's disk use keeps growing
([#4157](https://github.com/GetFelix/felix/issues/4157)). If you rely on retention to
bound such a stream, plan the disk for it before you move.

## Failover

Failover never needs the control plane, and there is nothing to turn on: when a
shard's leader dies, its Raft group elects a new one among the copies that are
left. In-memory streams still have one owner that the control plane places, and
wait for it as before.

A durable stream set to `Leader` with several copies loses the records that only
its leader held when the leader's broker crashes, the process or the machine, and
the others elect a new leader, which takes 1 to 2 seconds. The records are lost
even if the broker restarts. 0.7.3 could keep them if the broker was back before
it was replaced, about 15 seconds by default: all of them after a process crash
on Linux, and after a machine crash those already on disk, if every follower was
behind that point ([#3103](https://github.com/GetFelix/felix/issues/3103)).

## Streams on `Leader`

In 0.8 a create that names no consistency gets `Quorum` for a durable stream and
for a cache, and `Leader` for an in-memory stream. A stream keeps the level it was
created with. If you recreate your 0.7 streams with the levels you saved, the ones
that were `Leader` stay `Leader`. To find them, look at the `CONSISTENCY` column
for every namespace:

```bash
felixctl stream ls --tenant acme -n payments
```

To switch one:

```bash
felixctl stream set orders --tenant acme -n payments --consistency quorum
```

The stream is not recreated and keeps its records. Each broker applies the change
once it has read it from the control plane. From then on a publish waits for a
majority of the copies, so it takes longer and can fail with `quorum_timeout`
when there is no majority. Acks already in flight keep the `Leader` level, and so
do records acknowledged before. `Quorum` survives a lost broker only with at
least 3 copies. With 2, writes stop while either broker is down, at either level.

A cache's level does not change when its writes are acknowledged, so there is
nothing to switch.
