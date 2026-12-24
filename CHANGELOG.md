# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

Felix is pre-1.0: the wire protocol and broker semantics may change between
minor versions. See [delivery semantics](docs-site/src/content/docs/architecture/semantics.md)
for what the current release guarantees.

## [Unreleased]

## [0.8.1] - 2026-12-24

Fixes for 0.8.0, in the brokers and in every client. Upgrade the brokers with a
rolling restart: 0.8.0 and 0.8.1 brokers work together meanwhile, and no setting
or stored data changes. Upgrade the clients too, in any order. Two fixes matter
most:

- An idempotent producer could write a batch twice (#4133).
- A 0.8.0 follower can still serve records that a trim removed (#4139). Until every
  broker runs 0.8.1, see
  [what to do](https://docs.getfelix.dev/deployment/upgrades/#raft_follower_read).

### Fixed
- `Client::finish` now also flushes connections the client has replaced, so it
  no longer returns success while `AckMode::None` publishes are still queued on
  one (#4061). It fails if one that ever sent such a publish cannot be flushed,
  even long after; the outcome of those records is then unknown. Publishing
  stays ended after a reconnect.
- A cache stream that fails no longer stops its worker in the client for good
  (#4062). The worker opens another, trying again with a backoff for as long as
  its connection lives, and each try is bounded by the connect timeout.
  Meanwhile the client's other cache streams take its requests. With none open,
  a request fails within about a second and the error says nothing was sent. A
  request already sent when its stream ended still fails and is not sent again.
- An MQTT message too large for a Raft shard (about 32 MiB) no longer panics the
  connection's task (#4077). This needs `FELIX_MQTT_MAX_PACKET_BYTES` raised
  above that size. Nothing is written for it: an MQTT 5 client gets `PUBACK`
  0x83 with reason string `record_too_large`, and the messages sent around it
  are still written. A 3.1.1 connection is closed. A shard's leader that refuses
  a forwarded one as too large is now reported the same way, not as
  `not_owner`.
- The refusal for a data directory with no `controlplane_group` file now names
  the file and where it belongs (#4096). When the directory holds shard data,
  it says first to copy the file from the broker's backup or old data
  directory. Every refusal that offers wiping a data directory now says what
  the wipe loses.
- A shard's first head trim, or first record with headers, no longer stops its
  Raft group's heartbeats while a marker file is synced, so a leader on a slow
  disk keeps the lead (#4103). The marker is still on disk before the entry.
- Python: Ctrl+C now interrupts a blocking `Client` call, which raises
  `KeyboardInterrupt` (#4132). An event or cache change that arrives with the
  signal is returned by the next read. An interrupted `group_poll` can still
  claim a record, which is held until its visibility timeout and uses one
  delivery attempt. An interrupted `handed.offset()` can be read again, and an
  interrupted `producer.close()` carries on.
- A control plane with one Raft member stays ready (#4154). It answered 503 on
  `/ready` and `/v1/system/ready` from about 5 seconds after it took the lead, so
  its container never became healthy and nothing that waits for it started.
- Idempotent producer: a batch could be written twice after another call on the
  same shard was refused and then cancelled (#4133). The producer now settles a
  batch in doubt by itself only when the call that sent it never read the answer,
  including a call cancelled just as the answer arrived. Every client built on
  the Rust producer is affected.
- Idempotent producer: cancelling a re-send of only the first batches of a run
  in doubt no longer makes the producer send the rest, which their caller still
  has to send (#4133).
- The C, C#, Python and TypeScript docs said to send a cancelled batch again,
  which can write it twice (#4133).
- C and C#: the Linux `libfelix`, in the release archives and in the
  `Felix.Client` package, now needs glibc 2.28 instead of 2.38, so it loads on
  Debian 10, Ubuntu 20.04, RHEL 8 and newer (#4134).
- A follower of a Raft stream shard no longer serves records below a head trim the
  leader already answered. It waited for the offset the leader's read index ended at,
  but in a 0.8 cluster a trim takes no offset, so a follower that had not received the
  trim passed the check. A subscribe or resume there could return the
  trimmed records instead of refusing the read as `too_old`. A follower now waits for
  the log entry itself, and so do the leader's own confirmed reads. During a rolling
  upgrade a follower redirects these reads while its leader still runs 0.8.0.
  A follower still on 0.8.0 can serve trimmed records until its broker is upgraded;
  `docs-site/src/content/docs/deployment/upgrades.md` says what to do until then.

## [0.8.0] - 2026-12-23

Every durable shard is now a Raft group, on one storage engine. 0.8.0 also
contains everything in its previews, listed in their sections below. Read the
[release notes](https://github.com/GetFelix/felix/blob/v0.8.0/docs/releases/v0.8.0.md)
and [Upgrading to 0.8](https://docs.getfelix.dev/release-notes/upgrading-to-0-8/)
first.

Breaking changes for someone coming from 0.7.3:

- There is no upgrade. 0.8 cannot read 0.7 data, so start a new cluster on empty
  data directories
  ([data directories](https://docs.getfelix.dev/release-notes/upgrading-to-0-8/#what-08-does-with-a-07-data-directory)).
- 0.7 clients cannot connect to 0.8 brokers, and 0.8 clients cannot connect to
  0.7 brokers ([moving to 0.8](https://docs.getfelix.dev/release-notes/upgrading-to-0-8/#moving-to-08)).
- The Postgres backend is gone. The control plane runs as a Raft group
  ([moving to 0.8](https://docs.getfelix.dev/release-notes/upgrading-to-0-8/#moving-to-08)).
- Every 0.7 token is refused, so brokers and clients need new ones
  ([moving to 0.8](https://docs.getfelix.dev/release-notes/upgrading-to-0-8/#moving-to-08)).
- The Helm chart refuses the values of a 0.7.3 release
  ([moving to 0.8](https://docs.getfelix.dev/release-notes/upgrading-to-0-8/#moving-to-08)).
- `FELIX_DURABLE_OFFLOAD_DIR`, `FELIX_SHARD_ENGINE=hybrid` and the Postgres
  settings stop a process from starting
  ([retired settings](https://docs.getfelix.dev/release-notes/upgrading-to-0-8/#retired-settings)).
- A create that names no consistency now gets `Quorum` for a durable stream and a
  cache ([streams on `Leader`](https://docs.getfelix.dev/release-notes/upgrading-to-0-8/#streams-on-leader)).

### Added
- `felixctl data restore-point --check DIR` reads a copy just made and names
  every shard in it that could not be restored to the backup point, or that is
  damaged or missing entries (#4014). `restore-point` makes the same checks
  before it cuts anything.
- A critical alert, `FelixShardsWithoutMajority`, for durable shards that lost
  the majority of their voters and take no writes. It reads the new
  control-plane gauge `felix_shards_without_majority`. `FelixShardsUnplaceable`
  does not cover these shards, because placement keeps them where they are.
- Warnings for a voter change that does not go through
  (`FelixRaftMembershipStuck`) and for a shard whose voters are not the brokers
  placement names (`FelixRaftShardsOffPlacement`).
- `FelixRaftShardOpenFailed` fires when a broker has not been able to open a
  Raft shard's copy for five minutes (#4017).

### Changed
- A broker refuses to start when `FELIX_DURABLE_OFFLOAD_DIR` is set. Shards on
  Raft cannot offload segments yet, and earlier 0.8 previews ignored the
  setting while retention deleted segments that had never been copied. Unset it
  to start. Copies that 0.7 made stay where they are.
- **Behaviour change:** a create that names no consistency now gets `Quorum` for
  a durable stream and for a cache, and `Leader` for an in-memory stream
  (`durable` false), in the control-plane API and in `felixctl stream create`
  and `felixctl cache create`. A create that names a level gets that level, and
  a stream create may now leave `consistency` out. A repeated create that names
  none finds the existing stream or cache at whichever level it has. Existing
  streams and caches, and patches that leave consistency out, do not change.
  `--consistency leader` (or `"consistency": "Leader"`) gives the old behaviour.
  `Quorum` protects a stream against losing a broker only with at least 3
  copies, and the replication factor still defaults to 1. A cache write is
  acknowledged once committed at either level.

### Fixed
- After a Raft shard's leadership moved to a broker outside its set, the
  brokers left outside the new set, the old leader among them, kept sending
  clients to a voter of the old set (#3992). If that broker was down or cut
  off, a client that entered through one of them could not reach the shard.
  They now read the group's voters again until the new leader is among them,
  and while a move runs they prefer a voter that is up. Those reads back off
  per shard, so one stuck shard no longer slows them for the others, and a
  read that fails is tried again on the same backoff.
- A write, read or lease claim that one broker forwards to another no longer
  reaches a stream or cache that was deleted and created again under the same
  name (#3998). On Raft shards the forwarding broker did not say which one it
  meant and the owner did not check, so a broker with stale routes could write
  into the new one. The owner now refuses such a request with nothing written,
  and the client gets `shard_unavailable`, which it retries. This restores the
  v0.6.1 fix (#1324), which the Raft engine had bypassed. During a rolling
  upgrade from a 0.8 preview, a forward to or from a broker still on the preview
  is not checked.
- An atomic commit that writes nothing no longer stops head trims and Raft
  retention on its shard (#3999). One commit with a wrong `expected_offset`, or
  one the shard's group refused, used to mark the shard as holding a commit, so
  every later trim was refused and the shard kept growing until its state was
  reset or reopened. A commit now blocks trims while its outcome is unknown and
  for good once it lands. If the outcome is never learned, the next trim looks
  for the commit in the log.
- On a standalone broker that follows a control plane, a write to a durable cache
  that was deleted and created again no longer goes to the deleted cache once the
  broker has applied the delete (#4001). That write was acknowledged and then
  lost, and a read could return the deleted cache's value. The old cache's Raft
  group now closes with the delete, and an operation that arrives before the new
  group opens is refused as retryable.
- An idempotent publish to a Raft shard now counts against `pub_inflight_bytes`,
  `pub_conn_inflight_bytes` and `pub_conn_total_inflight_bytes` until it is
  answered, as a plain publish does (#4002). Before, it stopped counting once it
  was proposed, so with slow followers one producer could have far more in memory
  than the budgets allow.
- Deleting a stream no longer closes the Raft group of an older cache with the
  same name (#4003). Before, every broker closed its copy of the cache's group:
  the cache's watches ended, and cache and counter calls failed until the group
  reopened and elected a leader. No data was lost.
- A Raft shard's log no longer keeps the index of every sealed segment in
  memory (#4015). That took about 6 MiB for each retained GiB of small records,
  and a restart loaded all of it again. The indexes now share one cache for the
  whole broker, and `FELIX_DURABLE_MAX_OPEN_SEALED_SEGMENTS` (1,024 by default)
  bounds it again. All loaded indexes together take at most 1 MiB for each slot.
- A read near the start of a long Raft log no longer opens every segment after
  the one it reads.
- An MQTT publish through a broker that holds no copy of the stream is forwarded
  to the shard's leader again (#4030). The broker looked for its own copy before
  it looked up where the shard is served, and refused the message as an
  unavailable stream when it had none. v0.7.3 forwarded it. In a cluster with
  more brokers than copies, a device could publish only through some of the
  brokers. A broker without a copy now also waits for the next leader during an
  election, and sends a batch of queued messages in one forward, as a follower
  does. When the shard's leader is in a region the broker cannot forward to, the
  message is refused `not_owner` at once, on a follower too, instead of after the
  forward budget.
- **Brokers report append metrics again.** `felix_storage_append_records_total`,
  `felix_storage_append_bytes_total` and `felix_storage_append_batch_records`
  stayed at zero on a broker whose streams are on Raft. They count again, on
  every replica.
- A Kafka produce whose shard closes just before it is written gets
  `NOT_LEADER_OR_FOLLOWER`, so the producer sends it again to the new leader
  (#4076). The broker answered `INVALID_REQUEST`, which producers do not retry,
  so an ordinary shard move could fail a batch. Nothing of it is written. An
  `acks=all` produce to a `Quorum` stream that committed just before the close is
  now answered as written. It could get `NOT_LEADER_OR_FOLLOWER`, and a producer
  without idempotence then wrote its records twice.
- A Kafka batch that a Raft shard can never take in one write, because it holds
  too many records or too many bytes, gets `MESSAGE_TOO_LARGE` instead of
  `NOT_LEADER_OR_FOLLOWER`, which made the producer retry it until its delivery
  timeout (#4076).
- A `Client`, and every language client built on it, now publishes through all
  of a broker's listeners (#4078). It used only the port it was given, so on a
  broker that binds several (`FELIX_QUIC_LISTENERS`, 4 by default from 8 cores)
  one core read all of its traffic. A stream's shards are now shared out evenly:
  a client publishing to 48 shards puts 12 on each of four listeners. It opens
  one connection per listener as it needs them, within `cluster_conn_pool`. A
  client that does not publish still holds one connection per broker, and so
  does any client of a broker with one listener. Publishes wait at most 250 ms for a listener port the client cannot
  reach, and then use a connection that is up.
  **Check your connection cap:** a client that publishes to many shards or
  streams now holds up to four connections to a broker with four listeners,
  where it held one. They count against the broker's
  `FELIX_MAX_CONNECTIONS_PER_IP` (512 by default), so 128 such clients behind
  one address reach it. Set `cluster_conn_pool` to `1` to keep one connection.
- A plain `Connection` shares out a wide stream's shards the same way. It had a
  connection to every listener, but all of a stream's shards after the first
  four went over one of them.
- Against a broker with several listeners, small records published one at a time
  over many shards may be sent in smaller groups, because they now go over one
  publish stream per listener where they shared one. Batching them in the
  application (`publish_records`) avoids that.
- A client that asked for a stream's shard count before the broker knew the
  stream kept all of its keyed publishes on one publish stream until it
  reconnected. It now asks again. Until it has the answer, the broker refuses
  its keyed publishes to a stream of several shards with `stale_width`, or
  drops them if they ask for no acknowledgement. `Client` retries a refused
  one; with a plain `Connection` the application does. In that window
  `publish_records` could put records with different keys on one shard. It no
  longer does with the default settings. It still can with round-robin
  publishing, or with `publish_shard_streams` at 0 and one listener (or
  `cluster_conn_pool` at 1).
- A publish stream that breaks while its connection stays up no longer keeps
  failing the publishes sent to it. Its queue stayed open after the failure, so
  the client went on using it.
- The default log level no longer logs every Raft heartbeat of every shard
  (#4082). A broker with 48 shards wrote about 240 lines a second while idle.
  Leader changes are still logged, and `RUST_LOG` still overrides the default.
- `restore-point` and `rotate-storage-id` refuse a backup taken on 0.7, or any
  other directory with a log that is not a Raft copy, and change nothing (#4085).
  Before, they gave the directory a new storage id and reported success, and the
  broker then refused to start on it. The error names each shard directory at
  fault. 0.8 cannot serve 0.7's data, so restore such a backup on 0.7.
- A read of a durable stream while its shard closes no longer returns records
  that may not be committed (#4088). Once the shard's Raft group had closed, a
  Kafka fetch or list offsets on a `Leader` stream could read to the end of the
  log, and a new leader may cut records there. A consumer could see a record that
  then disappeared, or keep a position past the new end. The broker now answers
  `NOT_LEADER_OR_FOLLOWER`, and the consumer goes on at the new leader. A
  consumer-group poll had the same gap, and on a standalone broker so did
  subscriptions, history reads and offset lookups. They get the retryable error a
  closed shard already gave.
- `felixctl raft reform` works when the control plane keeps its metadata in Raft
  (#4100). In earlier 0.8 previews every shard was reported as blocked. A blocked
  plan names the brokers that did not answer and those that lack
  `raft_reform_offsets`.
- `felixctl raft reform plan --restore-point` starts each shard from the copy that
  ends at the backup point (#4109). In earlier 0.8 previews a stream shard could be
  blocked with `the base ends at offset N, not at the backup point's M`.
- After a re-form or a restore from a backup point, brokers whose copies were
  emptied join each shard again (#4113). This needs every control-plane member on
  0.8.0 (metadata level 64).
- `felixctl raft reform apply` checks what it needs before it stops any copy (#4113,
  #4107). A shard it cannot start ends as `failed`, with the reason. Fix the cause
  and apply the same plan again. If a registered broker is gone for good, delete it
  with `DELETE /v1/nodes/{id}`, which works only while no shard names it.
- Changing a stream's consistency now reaches every shard a broker holds, and
  shards it opens while the change arrives (#4118). Before, only shard 0
  changed: after a raise to `Quorum` the other shards were still acknowledged
  on the leader's lease until the broker restarted or reopened them.
- A client that asks what an ack means is no longer told that a majority holds
  the record on a replicated `Leader` stream. Such a publish is answered from the
  leader's log, so `copies` is now `leader`; only a `Quorum` stream says `quorum`.
  How publishes are acknowledged has not changed (#4120).
- A live backup of a busy cache can be restored (#4014). Taking a backup point
  holds cache snapshots back for ten minutes, so the copy still reaches below
  the point. The caches' logs grow by what is written in that time, at most
  1 GiB for a shard and 5 GiB for a broker before snapshots resume.
  `felix_broker_raft_backup_holds_ended_total` counts a shard that reached one.
- `felixctl backup-point` works on a cluster that has an in-memory stream.
  Before, the stream's shards had no broker to vouch for them, so every point
  failed. The command now asks the control plane which streams are in memory,
  leaves their shards out, prints them, and lists them in the manifest under
  `in_memory`. A durable shard that no broker vouches for still fails the
  point.
- `felixctl data inspect segments` checks Raft shards (#4018). It read only the
  record logs of older releases, so it reported every Raft shard as clean and
  empty. It now verifies every frame, finds entries missing between a shard's
  snapshot and its log, and says what an open would do. A directory it cannot
  read is an error with exit status 1, and `inspect records`, which does not
  read Raft logs, says so.
- The shipped alerts work on Raft shards. `FelixRetentionFailing` reads
  `felix_broker_raft_retention_trims_refused_total`; before, it read a counter
  that no 0.8 broker records. `FelixOffloadFailing` is gone, and so are the
  dashboard panels for append throughput and offload, which stayed empty.
- A Raft shard that cannot open is reported, not only logged (#4017). The open
  counts in `felix_broker_shard_open_failures_total`, the new gauge
  `felix_broker_raft_shards_open_failed` says how many still fail, and
  `felixctl inspect shard` shows the copy as `failed` with the error.
  `inspect shard` also shows the error of a copy a storage error stopped.
- A Raft shard that cannot open is tried again less and less often, up to once a
  minute or ten times what the open took, at most ten minutes (#4017). Reading a large damaged log
  on every pass held up the broker's other shards.
- `FELIX_DURABLE_VERIFY_ALL_ON_OPEN` and `FELIX_DURABLE_MAX_RECORDS_PER_READ`
  act on Raft shards (#4016). With the first, a shard whose log holds a damaged
  record anywhere does not open.
- A broker logs a warning at start for each storage setting that no shard acts
  on: `FELIX_DURABLE_ROLLOVER_THRESHOLD_PERCENT`,
  `FELIX_DURABLE_MAX_OVERSHOOT_PERCENT`, `FELIX_STORAGE_IO_URING` and
  `FELIX_STORAGE_COMPACTION_BYTES_PER_SEC` (#4016).
- A shard read (`Client::read`, `subscribe_range`, `offset_for_time`, group
  describe and dead-letter listing) now replaces a connection whose broker no
  longer answers and asks again from one that does. Before, every retry dialled
  the dead broker in use until the call gave up, so losing the first seed
  stalled reads until the client was rebuilt.

### Performance
- When publishes back up on an in-memory stream's shard, they are written and
  answered together, as a durable stream's already were (#4066). Sending small
  messages one at a time from many clients that share an identity takes less
  broker CPU per message.

### Documentation
- "Restoring" on the backup page no longer gives steps for an engine 0.8 does
  not have. It says what a cluster and a standalone broker each need after a
  restore, and that a 0.7 backup cannot be restored on 0.8 (#4085).
- The scaling and Kubernetes pages now say to wait, before stopping a drained
  broker, until `felix_broker_raft_shards_off_placement` is 0 on every broker.
  The old check looked only at assignments, which name the replacement before
  its copy can vote, so stopping the broker then could leave a shard without a
  majority.
- The shutdown, scaling and shard-move pages describe what 0.8 does: a stopping
  broker does not wait for the followers of a `Leader` stream, `max_shards` does
  not limit replacement copies, and `felixctl shard moves` does not list drains.
- The backup runbook copies the files a Raft shard has. It named `.log` and
  `.index` files, which 0.8 does not write, so a backup made by following it
  held no records. It now gives a shell function that copies the whole shard
  directory in a safe order, in `sh`, `bash` or `zsh`, and fails when the copy
  lacks a file a restore needs. The backup test runs that function from the
  page.
- The metadata Raft docs say that 0.8 has no tested recovery once a majority of
  control-plane members have lost their volumes, and what to keep if it happens
  ([#4034](https://github.com/GetFelix/felix/issues/4034)). They
  sent operators to `import-state`, but no command writes the state it takes,
  and to `raft/waive-lost`, which cannot finish without a majority.

## [0.8.0-preview.4] - 2026-12-18

0.8.0-preview.4 freezes storage format 9: a Raft entry is a record batch with its own
offsets. A Raft log or producer state from an earlier preview that holds a batch piece
is refused on open, and an earlier preview refuses a Raft copy this one has written, so
there is no downgrade. Roll every broker to this preview before the cluster finalizes the
new `raft_batch_entries` and `raft_cache_batch_entries` features: a build without them is
then refused at registration. An event batch that skips offsets now carries why, which changes
the 0.8 frame layout, so upgrade clients with the brokers. This is a preview: the 0.8.0
release gate (#2646) has not passed, and nothing here claims the 0.8.0 performance or
stability bounds.

### Changed
- Storage format 9 is frozen. A Raft entry is a record batch with its own base offset and count, so an entry's offsets are no longer its index, and an entry that holds no record (a leader's blank, a membership change, a trim, a group write) takes no offset past the offset-rule marker. Past the marker, a reader is told of skipped offsets only where retention removed records or a re-form lost or skipped them. A build that predates `raft_batch_entries` or `raft_cache_batch_entries` is refused at registration once the cluster finalizes them, and a Raft log from an earlier preview that holds a batch piece is refused when the open or a read reaches the piece. The docs and status tables now say so (#3359).
- A subscriber or consumer group that passes offsets a Raft re-form lost is now told `lost_in_reform`: the broker reads where the lost range ends from the re-form's epoch record in its copy, and reports the rest of the re-form's jump as `skipped_by_reform`. A run that covers both reports `lost_in_reform`. The broker logs the first lost run it reports for each log (#3359).
- The control plane now keeps an offset floor for a stream shard that started on Raft as well as for one that switched from the old engine, so its re-forms record where the lost range ends. This is metadata level 62. Below it such a shard keeps no floor, and a loss reads as `skipped_by_reform` (#3359).
- A Raft stream shard's leader now writes a publish of several records as one log entry once the cluster finalizes the new `raft_batch_entries` fleet feature. The entry takes one offset per record and is committed whole or not at all, so a conditional batch is decided once and an idempotent batch is deduplicated as a unit. A batch of one record and a Kafka producer's records are still written an entry per record. Every member applies both kinds. The feature needs `raft_snapshot_offsets`, `raft_reform_offsets` and metadata level 63, and every cluster finalizes it after registration. Once it is finalized, the control plane blocks a re-form plan that cannot use offset bounds. A packed publish larger than one Raft append (32 MiB) is refused with `TooLarge` (#3359).
- A Raft cache shard's leader now puts the cache writes that queue while it appends into one log entry, once the fleet finalizes the new `raft_cache_batch_entries` feature. It needs `raft_batch_entries`, and every cluster finalizes it after that one. Several writes can share one entry, so a write's version is the entry's first offset plus its place. Every write keeps its own answer, and a refused conditional write takes its offset like an applied one. A cache snapshot whose log holds such an entry is written as version 3, carrying the offset after its last entry, and a build that predates this refuses it (#3359).
- A Raft leader no longer writes one entry per record ("pieces") for a conditional or idempotent batch of several records. Until the cluster finalizes `raft_batch_entries`, such a batch is refused before anything is written; a batch of one record, a Kafka producer's records and plain publishes are unaffected. A member refuses a piece entry (Raft wire tags 4 and 10) from an older leader by name, and the tags are retired (#3359).
- A Raft log or producer state that holds a piece from an earlier 0.8 preview is refused, never repaired: a frame of retired kind 9 fails the open with `RetiredPiece`, and a producer snapshot, `producers.forgotten` file or installed stream snapshot that names a batch cut into pieces fails with an error that says so. Such a copy, or cluster, starts again on empty directories (#3359).
- `raft-reserved` (version 2) keeps an offset bound beside the reserved index, and `raft-epoch` (version 2) can keep each re-form's first offset and the end of the offsets it lost. Version 1 files still read, as offsets bounded by their indexes. A rotation carries the higher of each number. The control plane records a re-form base's first offset and lost range end from metadata level 61; below it, and until then, `raft-epoch` stays version 1, byte for byte. Re-forms still give out the same offsets: the bounds move to offsets in a later change (#3359). `raft-reserved` is written as version 2 on every raise, open, start and rotation with no level gate, so there is no downgrade: an older 0.8 preview refuses a Raft copy on open. A copy's epochs are compared without their offsets, so a copy written before the record kept them is still brought up to it, and a lost range may not end below its base's end.
- A Raft leader's floor report now carries the offset after its committed
  entry, and the control plane keeps the highest one beside the shard's
  offset floor (metadata level 60). Re-forms still start from the index
  floor; the offset is what they will read once an entry holds a batch of
  records (#3359).
- A Raft copy starts a re-formed epoch at the first offset its `raft-epoch` base records, and the re-form survey reports each copy's reserved next offset. A new baseline fleet feature, `raft_reform_offsets`, finalized from metadata level 61, lets a control-plane re-form take the epoch's first offset from the offset bounds (the floor's next offset, every reservation, every earlier epoch's first offset, the carried trim floor) instead of its first index. Until it is finalized a re-form starts its offsets at its first index, as before, and the control plane refuses a base that starts them lower. An abandon records its base's first offset and lost range once every control-plane member is at level 61. A 0.8 preview broker without the feature is refused at registration, and a plan keeps the first index while any broker it asks does not report the feature, such as one that was down when the feature was finalized (#3359).
- The re-form survey reports each Raft copy's next offset and the offset after each probed entry, so a re-form plan bounds the epoch's first offset by where each copy's offsets really end and starts the lost range at the base's next offset. A broker that leaves them out is read by index, as before. A Raft leader now caps how fast it gives out offsets when it proposes: 2^13 offsets per millisecond with a burst of up to 2^21, which the restore time line relies on. A new leader waits about half a millisecond before its first publish, and a publish larger than 4096 records waits until the cap covers it. A publish of more than 2^21 records to a Raft shard is refused with `invalid_request`, and the broker stops merging queued publishes into one proposal at that count (#3359).
- Event batches and group records now say why offsets were skipped (#3359).
  An event batch with `skipped_before` (flag `0x0800`) carries a `u8
  skip_reason` after the count, part of the 0.8 layout rather than a bit of its
  own, and a group record carries `skipped_reason` beside a non-zero
  `skipped_before`. The reasons are `removed`, `lost_in_reform` and
  `skipped_by_reform`. The broker reports a run over a re-form's gap as
  `skipped_by_reform` and every other run as `removed`. The Rust client exposes
  `Event::skip_reason` and `GroupRecord::skipped_reason`, the C API adds
  `felix_event_skip_reason` and `FelixGroupRecord.skipped_reason`, and the
  Python, Node and .NET bindings expose the same fields.
  A reader accepts a reason code it does not know and reports it as
  `unknown` (`FELIX_SKIP_UNKNOWN` in C), so a later release can add a reason
  without ending subscriptions.
- A broker without durable storage runs each cache as a memory group, a
  single-voter Raft group over a log kept in memory, in place of the separate
  in-memory cache store (#3361). Puts, reads, conditional writes and TTLs
  answer as before. A value is now deleted when it expires rather than when it
  is next read, and a version is the group's log index plus the time the group
  opened. Counters stay refused and watches unadvertised on such a broker.
- `serving::quic::serve` refuses a broker with a cache log or counters, which
  only the Raft groups it does not start can serve; start them with
  `node::start_standalone_engine` and call `serve_with_shutdown` (#3361). A
  cache or counter operation that reaches a broker running no shard groups is
  refused as fatal rather than retryable.
- A conditional publish, commit, head trim or state read on a durable stream
  goes only through the shard's Raft group (#3361). A broker that routing
  names for the shard but that runs no group for it answers
  `shard_unavailable` (not ready) and writes or reads nothing. An in-memory
  stream takes none of these requests. The broker that serves its shard
  refuses them with the "needs a durable stream" error. Any other broker
  answers from routing, with `not_leader` or, while the owner is unknown or
  unreachable, a retryable `shard_unavailable`, so a client that follows
  redirects gets the refusal from the owner. On a standalone broker a refused trim no
  longer opens the stream's memory group.
- A cache watch change can now say how many offsets the watch passed over and
  why (#3814). `cache_event` gains `skipped_before` and `skipped_reason`, using
  the same reasons as event batches and group records. Both are sent only to a
  client that offered `0x0800` and left out when the count is zero, so other
  clients get the frames they always did. The Rust client exposes
  `CacheChange::skipped_before` and `CacheChange::skip_reason`, the C API adds
  `skipped_before` and `skipped_reason` to `FelixWatchItem`, and the Python,
  Node and .NET bindings expose the same fields. The fields are reserved: the
  broker never passes over a hole in a cache watch today, so the count is 0
  and neither is sent.
- A Raft member answers which term its shard is served in, and only after the
  broker has brought the stream to the committed tail (#3829). The engine's
  `WriteFence` is replaced by `TermHook` (`term_starting`, `term_ended`,
  `handing_over`): a term is served once `term_starting` answers, and closes
  before `term_ended` is called. `EngineHost`, `Host` and `WriteFence::quiesced`
  are gone.
- The control plane's metadata store is now one type, `MetadataStore`, over a write port with an in-memory and a Raft adapter. The `ControlPlaneStore`, `AuthStore` and `ControlPlaneAuthStore` traits and the `RaftStore` forwarders are gone, and a Raft member still refuses reads until it has caught up. REST responses and Raft entries are unchanged (#3831).
- An in-memory stream's consumer groups run on the stream's memory group, the
  same reader a durable stream's Raft group uses (#3833). Their state lives in
  that group's memory, so a broker restart loses it along with the stream's
  records, as a move of the shard already did.
- A shard assignment's ten `raft_*` fields now live in one `RaftGroupRecord` that only the store's apply fills in, so placement cannot set them and a write drops the record with one assignment instead of two hand-kept lists. The JSON is unchanged, field for field (#3834).
The cluster client sends a batch without copying its records, which it did on every send attempt (#3857).

### Removed
- The broker's move hold (#3361). A write that reaches a broker while an
  in-memory shard is between its owner's release and its successor taking over
  is refused as `shard_unavailable` / `moving` at once, with nothing written,
  and the client retries; a forwarded write is no longer held at the owner
  until its routes catch up. `FELIX_SHARD_MOVE_HOLD_MS` and
  `FELIX_SHARD_MOVE_HOLD_MAX` have no effect, and the metrics
  `felix_broker_shard_move_held_total`, `felix_broker_shard_move_hold_seconds`
  and `felix_broker_shard_move_hold_refused_total` are gone. Durable shards
  were never held: their Raft group names the leader.
- The hybrid's consumer-group stores are gone: `GroupReader`,
  `ConsumerGroups`, `DeadLetters` and `Broker::with_consumer_groups` (#3833).
  `Broker::with_group_settings` carries the visibility timeout, attempt bound
  and in-flight cap. A broker no longer opens `groups/` or `dead-letters/`
  under its data directory, and starts on one that still has them. A backup
  point that names `group_cursors` or `group_dead_letters` still restores; those
  keys are ignored.

### Fixed
- On a Raft stream past the offset-rule marker, a client read that starts at the oldest
  record is served instead of refused as trimmed. The check used the oldest entry's index
  as an offset, so after a purge a reader starting from the earliest record was sent past
  records the log still held (#3359).
- A duplicate idempotent publish on a Raft stream past the marker waits for its own
  entry to be durable. The wait took the record's offset as an index and could return
  before that entry was synced (#3359).
- The producer table and the cut batches a snapshot carries are counted by each entry's
  base offset past the marker, so an append that mixes a trim with a batch, or a log
  whose indexes run ahead of its offsets, keeps the same table live and after a
  reopen (#3359).
- A purge, an append past the log's end, a snapshot install or an open that has no
  recorded end for an entry past the marker now fails with an error. These were debug
  assertions before, and a release build numbered the entry as one past its index (#3359).
- A reader's committed or durable bound that falls below a Raft log's oldest entry now
  stops at the oldest offset. It used the entry's index as an offset, which past the
  marker could let a reader past records not yet committed (#3359).
- A duplicate publish whose batch a snapshot install reset away answers at once. The
  durable wait looked for an entry past the log's end and failed (#3359).
- Lease reads on a 4 to 7 core broker no longer wait seconds while hundreds of shards open at once (#3808). On such a broker stream groups run on the broker runtime, and a cache group's heartbeats waited behind them to be batched, sent and answered. The cache group's Raft heartbeats, votes, pre-votes, leadership transfers and read indexes now go to a second internal listener whose connections and handlers run on a 2-thread runtime of their own. Brokers find the listener through the new `RAFT_CONTROL_PORT` handshake bit and use it only where the dialled port is the peer's listener port. A peer without the bit sees the same handshake bytes as before. Control messages take that listener only while the broker runtime has run within the peer deadline (800 ms) and no append or other request to that peer has gone unanswered for longer than the request timeout (5 s), so a leader whose broker runtime or data path stalls still stops heartbeating and its followers elect. The data path gets the longer window because slow requests are normal under load. A peer that gets no other traffic keeps its heartbeats on the control listener. In paired lease canaries the slowest lease read under load fell from 0.85 to 2.0 s to 0.20 to 0.76 s, and the slowest cache heartbeat round from about 0.8 s to 0.026 to 0.053 s.
- A re-form plan now decides whether to start an epoch at its offset bounds
  from the features each broker lists in its survey answer, not from the
  broker's node record (#3817). A broker rolled back after
  `raft_reform_offsets` was finalized is refused at registration, which
  left its old record and features in place, and it could still answer the
  survey and pad its epoch by index while the others started at the
  recorded offset. An answer without the list counts as lacking the feature.
- `FELIX_GROUP_MAX_IN_FLIGHT` now caps a Raft shard's groups, and a capped
  poll counts in `felix_group_polls_capped_total` (#3833).
- On a Raft metadata group, a re-form's epoch write now goes through the
  metadata log (#3838). The leader applied it to its own state alone, so
  followers never saw the new epoch, a leader change lost it after the
  broker was told it was written, and a snapshot from that leader carried
  state the log did not have. The write is also refused (409) until every
  member is known to be at the level it needs, and the shard's apply line
  ends `failed`, as the docs already said.
  An epoch write that timed out is tried again by the next request, and a
  retry that finds the epoch written below metadata level 61 reads it as
  written instead of failing the shard.
- On Raft, a commit sent to a follower whose replication was idle no longer waits in a heartbeat batch. openraft sends such a commit as a stream of one append, the shape the broker took for a heartbeat, and the follower's next write waited behind it for the batch window. Right after an election this held the first write to one follower. Heartbeats now come only through openraft's heartbeat client, and only those are batched (#3849).
- A Raft leader cut off from its majority no longer starts a placement
  transfer. Its peers still counted as answering for a few seconds after the
  cut, so it closed its term for a hand-over it could not flush, and the
  claims it held were redelivered. It now asks a leadership round first and,
  with no majority answering, holds the transfer (`why="unheard"`), for longer each
  round while it stays cut off (#3867).

### Performance
- A single-node durable stream under heavy writes no longer stalls for up to 100 ms whenever its log rolls a segment faster than the disk can seal the last one. The log now writes on, and the leader holds new writes before they reach Raft until the seal lands, or until 2.5 s after each was queued. A group with one voter is no longer paced to its disk. `felix_storage_raft_log_ceiling_wait_seconds` is removed, since nothing waits there any more (#3870).
- A durable stream's leader whose disk cannot keep up holds new writes for a shorter time. It now holds them once one segment is waiting to reach the disk, where it used to let nearly two build up. On a disk that takes about 265 MB/s, that had stopped writes for about 2.3 s at a time (#3887).
- Subscribers served by a follower get records sooner. The leader held the news of a commit for 1 to 2 ms, hoping to send it with the next write, and a follower delivers nothing until it hears. It now sends it at once. With four subscribers on a follower and a batch every 1.6 ms, the median delivery falls from 2.4 to 0.9 ms, for about 14% more broker CPU (#3907).

## [0.8.0-preview.3] - 2026-12-12

0.8.0-preview.3 keeps every Raft log in batch-frame segments, so it cannot read Raft
shard data written by 0.8.0-preview.2 or older: start it on empty data directories.
Consumer groups gain a per-shard claims setting held by the shard's leader
(`group_configure`, `group_configure_stream`, `felixctl group configure --claims`).
The JSON publish messages are gone and a v0.8.0-preview.2 client's `publish_on_shard`
is refused, so upgrade clients with the brokers. This is a preview: the 0.8.0 release
gate (#2646) has not passed, and nothing here claims the 0.8.0 performance or
stability bounds.

### Security
- A single-use upstream token (an issuer with `single_use_jti`) is now accepted
  at most once across the whole control plane, not once per replica (#2844).
  The exchange records the token's `jti` in the replicated metadata log and
  answers only after that write commits; the first claim to apply wins, so a
  replay sent to another replica, after a restart, or after a leader change is
  refused with `401`. The record survives snapshots. It needs every member at
  metadata level 58; until then such a token is refused with `409`. Records now
  stay until they expire even when the issuer is deleted or stops asking for
  single use. `UpstreamOidcValidator::forget_issuer_jtis` and
  `OidcError::{TokenReplayed, ReplayStoreFull}` are removed, and
  `AuthStore` gains `claim_jti`.
- The control-plane Raft membership now records which incarnation of a data
  directory speaks for each member (#2911). Each data directory gets a random
  incarnation in `<data dir>/raft-incarnation` on its first start. Every Raft
  RPC names the incarnation it is meant for and its sender's, and a member
  refuses one meant for another incarnation, or sent by an incarnation other
  than the one its membership records (unless the sender names a later claim
  the member has not applied yet). A member that lost its volume claims its
  slot from the leader before it catches up, and answers no leader until that claim commits. So a
  wiped member's old process, if it is still running, can no longer vote or
  acknowledge appends for it, and the operator no longer has to revoke its
  certificate. Existing data directories get an incarnation on their next
  start and record it while voting, once every voter runs this release.
  Upgrade every member before relying on it, and do not downgrade one after:
  once an incarnation is recorded, members refuse Raft requests that name no
  sender. `FELIX_RAFT_TLS_REVOKED` still works and is the control for a stolen key. The membership's node type is now
  `MemberNode` instead of openraft's `BasicNode`.
- Under control-plane Raft peer mTLS, a member now checks which member answered
  when it dials a peer (#2912). A connection to member `N` completes only if the
  server's certificate names member `N` of this cluster, so a host that takes
  over a member's address with another valid member certificate can no longer
  answer votes, appends or snapshots for it. Each peer gets its own client and
  connection pool. `PeerSecurity::client` is now `PeerSecurity::client_to`, which
  takes the member id.
- The internal threat model now records what a peer outside the cluster can do
  on the internal port (#2920). Every hybrid replication, fence, seal and
  pre-vote request is refused from any sender without touching a log, and a
  test holds each kind to that. Forwards are not checked against the
  registered brokers, because the owner's list lags registration and a forward
  writes only what the client's own credential allows. The threat model and
  `docs/internal-protocol.md` say what that leaves open.
- A token from `/token/exchange` no longer outlives the IdP token it came from
  (#3600). The access token expires `FELIX_EXCHANGE_TOKEN_TTL_SECONDS` after
  the exchange or at the IdP token's `exp`, whichever is sooner, so a
  five-minute agent token no longer becomes up to 30 days of Felix access. An
  issuer's new `refresh_ttl_seconds` and a token's `felix_refresh_ttl` claim
  can shorten the refresh chain, never lengthen it past
  `FELIX_REFRESH_TOKEN_TTL_SECONDS`; at `0` the exchange issues no refresh
  token and leaves `refresh_token` and `refresh_expires_in` out of the answer.
  A malformed `felix_refresh_ttl` refuses the exchange with `401`. Refreshing
  no longer restarts the TTL of a chain an IdP token started: every
  replacement, and every access token a refresh mints, expires by the time the
  chain's first token did. Chains with no IdP token behind them, such as a
  broker's node credential, still slide, since a broker has nothing to
  re-exchange. Changing an issuer's `refresh_ttl_seconds` needs
  `tenant.manage:cluster:*`, like its other lifetime settings. Setting `refresh_ttl_seconds`
  needs every control plane member at metadata level 59, and below it an
  exchanged chain slides as before. Issuers and tokens
  without the new setting and claim behave as before, apart from the access
  token's cap. `TokenExchangeResponse::refresh_token` and
  `refresh_expires_in` are now `Option`s.

### Added
- The Python, Node.js, C and C# clients can subscribe to a bounded range (#1911).
  `subscribe` takes an `end` in Python and Node.js, C adds
  `felix_client_subscribe_range` and C# adds `SubscribeRangeAsync`. The
  subscription delivers every record below `end` and then ends by itself, and
  says it reached its end: `reached_end`, `reachedEnd`,
  `FELIX_CLOSE_REACHED_END` and `CloseReason.ReachedEnd`. The conformance
  catalogue gains `pubsub.range_ends_at_its_end`, which every client must pass.
- The perf gate has consumer-group cells (#2756). `queue-p100` runs by default (`queue-p1` is reported, not gating) and
  `queue-p1` and `queue-p1000` when named. Each drains an RF 3 stream through one group,
  acks every record, and is judged against v0.7.3 on records acked per second (0.97)
  and poll-to-ack p99 (1.10). `felix-loadgen --scenario queue` takes `--poll-batch`,
  `--consumers` and `--shards`, and acks every record it is handed instead of only
  the last one of each batch.
- Two Raft cluster tests measure the hand-over window: the longest stretch
  with no publish acknowledged across an operator move and a SIGTERM
  hand-over, held under 2 s. They also check the hand-over contract: no
  acknowledged write lost, none stored twice, nothing stored that was neither
  acknowledged nor answered outcome-unknown, no final refusal, and each
  outcome-unknown record stored at most once. A group call on the new leader
  must land without a `ProposalsStalled` refusal (#3330).
- `a_stopping_broker_hands_its_shard_over_under_load` retries retryable
  refusals and counts outcome-unknown answers apart from refusals (#3330).
- The cluster harness can hold a Raft voter change uncommitted:
  `Fault::WithholdVoter` makes the leader keep a membership entry from chosen
  members until the fault is healed. Debug and `fault-injection` builds only.
  Two tests kill the old leader and the destination inside a seat move's
  voter change and check that no member missing acknowledged records leads,
  no acknowledged record is lost, and both brokers rejoin (#3330).
- Format v9 gains the batch frame segment: one frame per Raft entry, holding the entry's index,
  its first offset and its record count, with its own scan, reader, writer and index. Recovery
  keeps or drops a whole batch, never part of one. No log writes it yet (#3359).
- The Raft frame log takes a re-form epoch's first entry past its base, at an epoch start named
  from the copy's `raft-epoch` file, with no gap segment. A reopen accepts the same jump and no
  other, and refuses a frame inside a segment that is not at its derived offset (#3359).
- A log of batch-frame segments for Raft, one frame per entry, with append, sync, truncation,
  purge, a restart after a snapshot and recovery. Each entry's base offset is derived from the
  one before it and an append stamped with another is refused. The Raft log does not use it
  yet (#3359).
- Format v9 frames gain a temporary piece kind for a record of a batch the Raft path still
  stores as an entry per record, keeping its place in the batch (#3359).
- The Raft log runs over a storage trait with two stores: the record log every group still opens
  on, and a frame store that keeps one batch frame per entry, with its own group commit, vote and
  commit id. Its fsync runs without the log's lock, and a write the disk refuses is cut back and
  retried. The frame store passes openraft's storage suite and the adapter's own tests (#3359).
- A Raft stream snapshot can carry the offset after its last entry, so a member that installs it resumes there (#3359). Snapshots carry it once the fleet finalizes `raft_snapshot_offsets`, as a new cluster does; until then they keep the older layout.
- A consumer group has a claims setting per shard, `durable` or `leader`, set with the new `group_configure` request, `felixctl group configure --claims` and `Client::group_configure` (or `group_configure_stream` for every shard). It needs `group.manage`, is kept through a seek or a delete, and `group_describe` reports it as `claims`. A group created by a client that offers `FEATURE_LEADER_CLAIMS` is `leader` until configured; one created by any other client is `durable`. Switching a group to `durable` writes the claims its leader holds before the answer, so none is handed out twice after a failover (#3360).
- A consumer group poll answered by a Raft shard names the term it was served in (an optional `term` on each group record, which clients ignore). The history checker uses it for two more group rules, 25 (a record is not held by two clients in one term) and 26 (a `durable` group's claims never overlap), and the history campaign runs a group on each list in both claim settings (#3640).
- `felix-sim` runs a consumer group on each shard (`FELIX_SIM_GROUPS=leader` or `durable`) while the nemesis moves leaders, and the history checker has two group rules: a drained group loses no acknowledged append (rule 23) and does not hand a record out again after its ack and every lower ack were answered (rule 24) (#3640).
- The simulator can run a group on durable streams and has tests that restart a member onto a damaged `raft-purged` or `raft-snapshot` file: the member must refuse to start, and an emptied directory refills from its peers (#3704).

### Changed
- The Raft parity matrix drives a release baseline with that release's own `felix-loadgen`
  (#2646). A current client refuses a broker that does not advertise the 0.8 baseline, so the
  v0.7.3 side could not run with the current one. Cells its loadgen cannot drive go in
  `BASELINE_NA`. The first run against v0.7.3 is in `scripts/perf/raft-parity/results/`.
- The release gate judges single-node (RF 1) cells for 0.8.0 against the measured cost of
  the Raft path instead of 0.97 and 1.10 (#2646): throughput above 0.85, batch 1 p50 above
  0.85 turned over, p99 under 1.20, against a v0.7.x baseline only. On one node a Raft
  publish takes about 12-18 us longer at p50 and batched throughput is 11-15% lower than in
  v0.7.3 (GCP, Dec 5 2026). Every other cell keeps its bounds. See docs/release-gate.md,
  "Single node in 0.8.0".
- Every Raft group, stream and cache, now keeps its log in batch-frame segments. Copies, starts,
  restores, re-form surveys, retention, the broker's reads and the simulator all run on the frame
  store. A copy's saved commit is always `raft-committed`, so a directory emptied before a copy
  or an adoption no longer gets a record log's replica state. The control plane's metadata log
  stays a record log (#3359).
- Breaking: Raft shard data written by 0.8.0-preview.2 or older cannot be read. Those releases kept a
  Raft shard's log in record segments. A broker now refuses to open a Raft copy directory that
  holds record segments or a `replica` file, and names the directory, instead of reading it as
  an empty log. There is no in-place upgrade: start on empty data directories (#3359).
- On a Raft shard past the offset-rule marker a head trim takes no offset (#3359). `trim_ok`
  still names the expected offset, and the next record lands there too. A retry of a trim
  that landed finds its floor in force and writes nothing, where it used to be refused with
  `offset_mismatch`. The client guides' trim examples no longer add one to the offset.
- A consumer group's claims on a Raft shard are held by the shard's leader, so a poll no longer waits for a commit (#3360). Only a record handed out again writes an entry, its attempt count, so the attempt bound holds across a change of leader. A change of leader now hands every claimed, unacknowledged record out again at once, possibly while its old holder still works on it, and a first delivery can report attempt 1 again. Acks, dead letters, redrives and seeks stay durable. A group set to `durable` with `group_configure` keeps its claims across a failover.
- A new consumer group's claims setting comes from the client that creates it (#3360). A client that offers the new extended feature bit `FEATURE_LEADER_CLAIMS` (`0x200`, not in the 0.8 baseline) creates `leader` groups; the Rust client and the bindings built on it offer it. A group created by any other client, by its first poll or a `group_seek`, is `durable`, so a client built before the setting keeps durable claims. The setting is written in the proposal that creates the group. A group that exists keeps its setting whichever client polls it.
- On a Raft cluster, each in-memory stream shard a broker serves now runs as a memory
  group, a single-voter Raft group over a log kept in memory, and every write to it goes
  through that group (#3361). The group reads the control-plane lease before it takes a
  write and again before it answers one, and the broker closes it as soon as the control
  plane moves or releases the shard. A shard with no group on the broker takes no writes.
  Nothing changes on the wire.
- In a cluster the Raft engine serves in-memory stream shards itself
  (#3361), whether or not the fleet finalized `raft_memory_shards`, and the
  old in-memory serving path is gone. A broker still reports the feature, so
  a fleet that finalized it admits the broker. A broker upgraded from a 0.8
  preview starts its in-memory shards empty, as any restart does. Each shard's memory group is then the only gate a write passes, and
  subscribers get its records in the group's log order: two publishers racing
  on one in-memory stream no longer reach different subscribers in different
  orders. A write that a move or release interrupts is now answered as outcome
  unknown rather than refused. Conditional publishes, trims, consumer groups,
  Kafka produce and replay stay refused or empty on in-memory streams, and
  nothing is appended for them.
- `serving::quic::serve`, the single-node entry that the latency demo and tests use, now runs a broker without logs of its own as a standalone broker does: each in-memory stream shard is written through a memory group of one. Before, it wrote in-memory streams directly, a path no 0.8 broker started through `felix-broker` takes (#3361).
A standalone broker runs each in-memory stream shard as a memory group, so subscribers of an in-memory stream see one order on a standalone broker too. A standalone broker without durable storage now starts a memory-only runtime that runs these groups and opens nothing on a disk.
- The control plane refuses, at registration and with 409 `below_baseline`, a broker that does not report every 0.8 fleet feature except `publisher_principal` and `raft_written_commit`, since such a broker predates 0.8. It finalizes that baseline at the first registration on every cluster, including one restored from a backup or one whose brokers ran before, which kept their features off until an operator finalized them. `raft_written_commit`, which relaxes how often Raft logs fsync, is still finalized only on a new cluster: a restored cluster, or one whose brokers ran before, keeps fsyncing on every Raft commit until an operator finalizes it. A broker uses the baseline from its own start (#3362).
- `EXT_PUBLISH_SHARD` is in the 0.8 broker baseline (#3362). A client refuses an `auth_ok`
  that does not answer it, as it refuses one missing any other baseline bit, and no longer
  checks per stream before a named-shard publish. `felix_wire::broker_missing_baseline`
  takes the `server_flags_ext` word and returns the missing extension bits as a fourth
  element, `felix_wire::BROKER_BASELINE_FLAGS_EXT` names them, and
  `felix_wire::baseline_auth_ok` answers them. A broker or stand-in that builds its own
  `auth_ok` must answer `EXT_PUBLISH_SHARD` to a client that offers it.
- The `explicit_shard.negotiated` conformance scenario is now required (#3362). A client must
  refuse a broker without the named-shard extension, and the protocol suite checks that the
  reference broker answers the whole 0.8 broker baseline, extension word included.
- `publish_on_shard` and `publish_batch_on_shard` now send a binary batch frame that names
  its shard, under the new `EXT_PUBLISH_SHARD` extension bit (#3362), instead of a JSON
  `publish_batch`. The calls keep their signatures in Rust, Python, TypeScript, C and .NET.
  Clients offer the bit on every connection and refuse a broker that does not answer it,
  since every 0.8 broker does. `felix_wire::binary::PublishBatch`
  gained a `shard` field, and `encode_publish_batch_bytes_with_headers` a `shard` argument.
- A v0.8.0-preview.2 client calling `publish_on_shard` against this broker gets `unsupported`,
  since it sends the retired JSON `publish_batch` (#3362). A JSON publish on a uni stream now
  ends the stream, as any other unknown message there does. Upgrade clients and brokers
  together during the preview.
- Every subscription now ends at its first dropped batch with `subscription_lagged`, which
  names the offset to resume from, and always carries offsets and skip counts (#3397). A
  hand-written client that kept reading past an offset gap, or that expected a subscription
  without offsets, must change. The official clients already work this way.
- In `felix_replication`, `QuorumError` is now `CommitError` and `Credential` is now
  `NodeCredential` (#3415). Only code that depends on the crate directly is affected.
- A frame store's segment roll no longer syncs the retired segment under the log's lock, so
  openraft's core no longer stalls for the length of an `fdatasync` at every roll (#3452). The new
  segment keeps a provisional name until the next flush has synced the old one, and the open keeps
  or removes a provisional segment by checking that the old one ends exactly where it begins. Once
  a poison returns, the store no longer changes its directory: a change that passed its poison
  check finishes first.
- On a Raft shard, a refused `publish_if`, conditional `commit` or head trim appends nothing and
  consumes no offset (#3498). The leader sends each one to openraft as a write of its own,
  appended only if the log ends right before its expected offset in the term it was admitted at.
  Before, the refusal was stored as a blank entry that took an offset per record and a
  replication round. The refusal is still `offset_mismatch` with the shard's tail, answered once
  the entry the log ended at commits; if the leader loses its term or the deadline passes first,
  it is `shard_unavailable` and nothing was written. The append's blank rule stays behind the
  precondition, and `felix_broker_raft_conditional_backstop_blanks_total` counts any time it
  fires, which should be never.
- `ConditionalWrite::Refused` in `felix-client` now says what is true on every engine: nothing
  was appended, no offset was consumed, and the retry goes at `tail` after reading again (#3535).
- A planned Raft leadership transfer, such as placement moving a leader or a drain, keeps a leader-held consumer group's claims and attempt counts (#3360, #3542). Before it hands the shard on, the leader writes the standing claims and the counts of records it delivered and no longer holds, so the next leader hands a claimed record to nobody else and counts on from each count. Group requests on the shard are answered "not leader" while it does.
- The instructions-per-message gate gives aarch64 b1 its own 5% bound (#3649), set from the measured runner-to-runner spread recorded in `ipm-baseline.toml`. Every other cell keeps 3%.
- The ingest loadgen retries a publish the broker refused because the shard is still opening, for up to 10 s, instead of counting it as a failed send (#3666). Its JSON gains `failed_send_reasons` and `first_failed_send_ms`, and the perf gate's results.jsonl carries both.
- Acks of one consumer group that wait for the group's slot together are written as one
  Raft proposal, so a poll batch's acks no longer queue behind each other and write an
  entry each (#3681). An ack still answers OK only after its entry has applied. The queue
  scenario of `felix-loadgen` also reports the poll and the acks after it separately.
- felix-loadgen's pubsub scenario takes `--rate`, and the gate-perf workflow gains named-only `fanout-1k` and `fanout-1k-paced` cells (#3688). An unpaced fanout run reports how far the publisher got ahead of the subscribers, so the faster engine looked slower on delivery p99. The Raft parity matrix's `rf3-fanout` is paced the same way (`FANOUT_RATE`, 10,000 records a second), and `rf3-fanout-tput` keeps the unpaced run, gating delivered throughput only.
- A Raft shard is written and read through the `RaftShard` that `RaftEngine::shard` looks up once (#3720). `RaftEngine`'s per-shard methods (`propose`, `await_commit`, `read_bound`, `confirm_read`, the publish, trim, cache and consumer-group writes, and the rest) moved there without their shard key, so a write looks the shard up once instead of at each step. A shard with no member here is `None` from `RaftEngine::shard` rather than an error from each call. `StreamEngine::raft` returns the handle, and `StreamEngine::await_commit`, which never waited and ignored the generation and timeout it took, is now `StreamEngine::check_acknowledgeable`, a plain check.
- A broker now refuses to forward to or replicate with a peer from before 0.8. The peer handshake checks that the other broker offers the 0.8 baseline (forward offsets, pings, forward incarnations, record headers and the three sequenced forward kinds) and closes the connection otherwise, instead of greeting it the old way and falling back per feature. Upgrade every broker in a cluster to 0.8 before relying on forwarding between them (#3775).
- `felix-broker-service` always builds the Raft engine now, and `--no-default-features` compiles again (it only drops mimalloc). The `raft` feature is still accepted but does nothing (#3781).
- An idle shard costs less per member. The `Periodic` fsync and the retention pass run from
  one deadline heap per runtime instead of a task per log, and an idle log's tick starts no
  task. Each log keeps its own interval, and a slow fsync delays only its own log. The Raft
  membership driver and proposer futures every group keeps shrank from 12.5 KB and 4.6 KB
  to 2.4 KB and 0.6 KB.

### Removed
- The hybrid engine's internal peer kinds (38 of them: replication, fence, election and seal messages, and the `FromCopy` envelope) and 15 peer capability bits are retired. Their numbers are reserved and never reused, and a test holds every live kind and bit off them. A broker that receives a retired kind answers it as it did before (`Unavailable`, `UnsupportedKind` or `Malformed`, with the same detail), and the stream reads on. `INTERNAL_VERSION` is unchanged. The hybrid's `replica-set`, `switch-seal`, `copy-trust` and `copy-trust-kept` files are no longer written, and a broker removes them unread when it opens a directory that has them, so one that does not decode no longer stops the open. `felix_storage::run_state::copy_trust` is gone; `rotate_storage_id` is now `felix_storage::run_state::rotate_storage_id` (#2263).
- The hybrid shard engine's TLA+ specs are deleted (#2264): `FelixShard.tla`, which stayed
  only as the base of `FelixShardReads` and `FelixShardSessions`, those two, and
  `FelixShardMoveGiveUp`, with their 24 configurations and registrations in
  `scripts/check_tla.sh`. `FelixRaftReads` and `FelixRaftSessions` hold the same read,
  group commit and delivery properties on Raft. `TLA_COVERAGE` no longer takes operator
  names, which counted expressions in `FelixShard.tla`. `docs/formal/README.md` describes
  only the models that remain.
- The hybrid engine's cluster tests and harness setup are gone (#2265). The tests that
  only skipped on Raft or checked a hybrid mechanism are deleted, among them
  `routing/generation_start.rs` and `failures/fenced_caches.rs`, and the rest lose their
  hybrid branches. `ClusterConfig::joint_fence`, `control_plane_engine`,
  `joint_fence_broker_env`, `suite_runs_on_raft` and the skip-on-Raft helpers are
  removed, and `ClusterConfig::upgraded_fleet` is a plain `bool`.
  `FELIX_TEST_SHARD_ENGINE=hybrid` still stops a cluster start. The gate workflows no
  longer take an `engine` input.
- Gap segments are gone. A record log no longer writes or accepts a segment that starts past the
  end of the one before it, and the segment header's `FOLLOWS_GAP` flag and `gap_from` field are
  retired: `flags` must be 0 and the last four header bytes are reserved. A re-formed Raft copy
  keeps its jump in its frame log and `raft-epoch` file instead. `felix-log-tool verify` checks
  for contiguous offsets with no exception (#3359).
The write fence's gates, the servable set and the shard guard are deleted: nothing opened them on a cluster member, so a write that reached them was always refused. `GET /backup/offsets` no longer carries an always-empty `skipped` list.
- The broker's last in-memory write path that bypassed a memory group is deleted (#3361). Every in-memory publish, MQTT write and forwarded publish now goes through the shard's memory group, and one that finds no group on the broker is refused with nothing written. Before, a broker with no Raft engine wrote it directly and checked only its lease before answering.
- The broker's shard lifecycle and the stores that opened shards for it are deleted (#3361). The
  Raft engine opens every stream and cache shard, in-memory ones as memory groups, so nothing
  reached the lifecycle on a cluster member. The `felix_broker_shard_phase`,
  `felix_broker_shard_transitions_total`, `felix_broker_shard_stale_events_total`
  and `felix_broker_shard_move_seconds` metrics went with it.
  A shard `inspect` answer reports the phases `active` and `unassigned` only, and the not-serving
  reasons `not_assigned_here` and `opening` only.
- `TrimError` is gone, which breaks user code that names it. In Python, `except felix.TrimError` now raises `AttributeError` when an error reaches it. In TypeScript, `instanceof TrimError` throws a `TypeError`, and `err.kind` is never `"FELIX_TRIM"` (that is a TypeScript error-kind string, not a Rust name). Rust code that names `felix_client::TrimError` no longer compiles. A 0.8 broker serves head trims, so the client never raised it: remove those branches. `trim_before` no longer completes with `FELIX_STATUS_UNSUPPORTED` in the C API or `Unsupported` in C#; the status stays for record headers. On the broker, a publish stream's `AckOrder` no longer has a mode that keeps request order for plain publishes, since every 0.8 client answers them on completion (#3362).
- `CommitError::Unsupported` is gone, which breaks an exhaustive `match` on `CommitError` in user code: a 0.8 broker serves commits, so the client never raised it. A commit no longer completes with `FELIX_STATUS_UNSUPPORTED`; the constant stays, since head trims and record headers still report it. The client's per-stream check for the publish-width bit is gone too, because every 0.8 broker negotiates it (#3362).
- The Rust client no longer probes for what every 0.8 broker advertises: the shard-count, shard-owner, inspect, retained-watch, group-admin, claim-control and member-name checks and their "broker does not support" errors are gone, since the handshake already refuses a broker below the baseline. `Connection::supports_ack_on_commit`, `supports_stream_shards`, `supports_cache_shards`, `supports_shard_owners`, `supports_inspect`, `supports_group_admin` and `supports_group_claim_control` are removed. `felixctl` no longer reports a broker that "does not support inspect" and always asks the broker for shard owners. The C, Python and Node `supports` answers still carry those fields and report them as true (#3362).
- The retired-variable lists are gone (#3362). A retired `FELIX_*` name, the three control-plane
  baseline switches included (`FELIX_CONTROLPLANE_ACCEPT_BROKER_AUDIENCE`,
  `FELIX_CONTROLPLANE_LEGACY_UNSCOPED_GROUPS`, `FELIX_CONTROLPLANE_DELEGATE_UNBOUND_TOKENS`),
  is now reported like any name nothing reads. `FELIX_SHARD_ENGINE` stays known, and `hybrid` is
  still refused.
- A forward to an owner that refuses the credentialed kind is refused. It is no longer resent on
  a kind with no credential.
- The layout before 0.6 that kept one dead-letter log per group is no longer read, listed or
  deleted with a stream, and a stream's marker no longer carries a `shards` line.
- `Connection::supports_offset_for_time` and `Connection::supports_read` are removed, and
  `offset_for_time`, `read`, `inspect_shard` and `list_subscriptions` no longer check the feature
  first: every 0.8 broker advertises it. A client always sends its `publish_width`.
- The JSON `publish` and `publish_batch` messages are gone (#3362). Every publish is a binary
  batch frame. A broker answers a JSON publish with `unsupported`, naming the request type
  and id, and keeps the stream open. `felix_broker_json_publishes_total` goes with it, as do
  the deprecated `Publisher::publish_json` and `Publisher::publish_batch_json` and the
  `felix_wire::text` module. A hand-written client that still sends JSON publishes must
  move to the binary frames.
- `FELIX_QUORUM_READS` is retired. Every `Quorum` read on a Raft shard confirms leadership with a read-index round whatever it says, so `lease` only kept a broker from reporting `lease_free_reads`, which the 0.8 baseline now requires. A broker that finds it set warns at start that nothing reads it (#3362).
- Storage reads and writes only segment format v9 (#3387). A broker now refuses to open a
  data directory written by a 0.7 or earlier build, because 0.8 starts fresh and has no
  upgrade path. The `record_generations` fleet feature is removed, and every log writes
  format v9. A log that is not a Raft log stamps generation 0 on its records.
- Both `FelixShardReplicasHalted` alert rules (the Prometheus rules file and the Helm
  chart's) are gone with the hybrid engine (#3415). Alert on `FelixRaftShardStopped`, which
  fires on `felix_broker_raft_shards_stopped_on_storage_error`, instead.
- `FELIX_REPLICATION_REBUILD_MAX_CONCURRENT`, `FELIX_REPLICATION_REBUILD_BYTES_PER_SEC` and
  `FELIX_SHARD_MOVE_BYTES_PER_SEC` are retired (#3415). Nothing reads them. If one is still
  set, the broker logs at start that it is retired and has no effect, and carries on.
- The `felixctl` columns `halted`, `restoring`, `lag_records`, `caught_up` and `drained` are
  gone, matching the API fields removed in #3438.
- The release gate's `engine` input no longer offers `hybrid` (#3396). Only `raft` is offered.
- The hybrid durable claim path in publish is gone: a Raft cluster never took it, and a durable publish whose shard has no Raft group on the broker is now refused as not served. `FELIX_BROKER_PUB_FLUSH_CONCURRENCY` no longer does anything and is removed (#3714). `publish_direct` on a broker without a router used to append such a publish to the stream's local log and now refuses it too.
- Brokers no longer ask peers which shard engine they run, and `felix_broker_shard_engine_refused_total` is gone. Raft is the only engine, so the check guarded nothing (#3719).
- The `Engine` trait in `felix-replication` is gone. Its one implementation, `StreamEngine`, keeps `await_commit`, `read_bound`, `records_end` and `confirm_read` as plain methods, and `admit_local_ack` and `placement_changed`, which did nothing there, are removed (#3720).
- An idempotent publish to a durable stream whose shard has no Raft group on the broker is refused as not served, like a plain one; the branch that appended it to a local log is gone (#3739).
Removed the hybrid-only `Broker::append_generation_start` and the stint-start bookkeeping behind it. A Raft leader's new term is recorded by its blank entry, so nothing writes a generation-start record on the publish path. (#3750)

### Fixed
- A frame over the broker's limit is now refused with a typed error instead of a closed stream: `limit_exceeded`, `detail.reason` = `frame_too_large` and the limit in the new `detail.limit_bytes`. The Rust client returns it as a `BrokerError` (with `limit_bytes()`) for a publish, a commit and every other request, and Python and Node.js show the limit in `err.detail` (#1624).
- `state_get`, `state_get_on_shard` and `offset_for_time` refused by the stream grant now return a typed `BrokerError` (code `Forbidden`), as `subscribe` does, instead of an untyped "unexpected answer" (#1753).
- A start keeps the hybrid's `copy-trust` files when any store of the data directory
  (`caches`, `groups`, `dead-letters`, `counters`, not only the root) holds hybrid shard
  data, using the same check the broker refuses such a root with. The scan runs only when
  there is a `copy-trust` file to remove. A new test drives the broker's refusal through a
  full clustered start (#2265).
- The "OS granted far less UDP socket buffer than requested" warning is logged once per process instead of once per endpoint, so a process that opens many endpoints no longer repeats it (#2503).
- A consumer group no longer hands out a record again while its extended claim still stands, after a shorter claim beside it lapses (#2753).
- A subscriber on a broker that follows a Raft shard no longer loses records when the
  follower catches up (#2946). The follower hands its subscribers everything it applied at
  once, so a lag longer than the queue holds overflowed a `DropNew` queue even for a reader
  that kept up. A subscriber whose queue fills now reads the rest from the log at its own
  pace and rejoins live delivery at the tail, without holding up any other subscriber. It
  ends with `subscription_lagged` only once its queue has had no room for 5 s.
- A Raft copy that holds a frame log is read as frames when a re-form surveys it, when a copy is
  judged or reclaimed, and when a start checks the vouch rule (#2640). Its last entry, terms,
  membership and trim entries come from its frames, and its saved commit from `raft-committed`.
  Read as a record log, it looked empty and uncommitted (#3359).
- A restored group claim at its attempt bound that lapsed on a new Raft leader is dead-lettered instead of being handed out once more (#3360).
- On a Raft shard, an ack of a redriven record that was not handed out since the redrive is refused with `stale_claim` and writes nothing (#3360). It comes from a consumer that held the record before it was dead-lettered, and taking it finished the redrive with no delivery. The record is delivered again.
- `felix-broker --help` prints usage and exits, and an unknown argument is refused, instead of either one starting a broker (#3383).
- Raft leader balancing no longer moves a leader away and then back on a healthy
  cluster (#3434). A broker gives leaders only down to its share and takes them
  only up to it, for each stream and within one of its share for the totals, and
  every move must lower the spread. Balance settles without handing any leader
  back. Totals now end within one of their share instead of within one of each
  other, and a balance move that would need a broker past its share, such as in
  a zone with no free seat or beside a capped broker, is not made.
- A Raft message shed at a peer's in-flight limit is no longer reported `Unreachable` (#3447). It is a retryable network error, so the peer is not backed off and not counted down by the shed itself. A peer that holds its slots and answers nothing still goes down through its timed-out requests. Connection, TLS and timeout failures are still `Unreachable`.
- The record-header restart tests close the old broker's logs before opening the directory
  again, so a client connection that outlives the stop no longer makes the reopen fail with
  "locked by another open" (#3514). `docs/durable-storage.md` says that code serving a
  `Broker` itself must call `Broker::shutdown_storage` before reopening its directory.
- Moving an in-memory stream's shard off a broker that is still up (a drain, an
  internal label, a region change or an operator move) no longer lets the old and
  new owner both take writes while the old owner's assignment feed catches up
  (#3526). The control plane now releases the shard first: the old owner stops
  taking writes, closes it and reports that on its heartbeat (`released_shards`),
  and only then is the new owner named. A move takes about one heartbeat
  interval longer. A write still unanswered two seconds after the close is refused
  at its answer. The operator move API and `felix_shard_move_steps_total` report
  the release as `owner_released`.
  A broker on an older release never sends that report, so a new control plane
  leaves its drained in-memory shards unavailable until it is marked down: during a
  mixed-version roll, upgrade brokers before the control plane, or stop an older
  broker rather than drain it.
- `felixctl stream create --routing modulo` now sends `modulo` instead of
  dropping the field, so the control plane no longer picks jump hash for it
  (#3533). Without the flag the request carries no routing and the cluster
  default applies.
- A refused publish is now counted once in `felix_publish_requests_total`, under
  the reason it was refused (`unroutable`, `not_owner`, `stale_width`, ...),
  instead of also as `error` (#3534). An alert on `result="error"` no longer
  fires on ordinary routing refusals during a leader change or placement.
- A refused `group_redrive` or `group_discard` is now reported as "group redrive
  refused" or "group discard refused" instead of "group dead letter refused",
  which names a different call (#3536).
- A broker no longer acknowledges a write it claimed under its lease once the
  lease has lapsed by the time the answer goes out (#3568). An owner paused past
  its lease could acknowledge a write after the control plane had already
  placed the shard on a new owner, whose history does not hold it.
  The answer now reads the lease again and reports `leadership_lost` (outcome
  unknown) instead. This covers plain, batched and idempotent publishes,
  conditional publishes and trims, MQTT and Kafka produces, forwarded
  publishes, cache and counter writes (direct and forwarded), and
  consumer-group polls, acks, nacks, dead-letter changes, seeks, deletes and
  claim extensions.
- The cluster test `a_retry_after_a_failed_fsync_is_not_trusted` failed now and then
  for no defect (#3571). Its one-off flush fault could land on a Raft mark flush. When a
  mark flush fails, the member stops, its mark log is rewritten from the synced marks,
  and it opens again; the acknowledgements it gives after that are sound. The storage fault file now
  takes `fsync_to=segments|marks` to aim a flush fault, and the test aims its fault at
  segment flushes. A new cluster test fails a mark flush and checks that every
  publish acknowledged before the failure and after the reopen survives a restart.
- Raft cache groups get a thread of their own again on brokers with four to seven cores. Since stream
  group threads start at eight cores, cache groups there shared the broker runtime with every stream
  group, and lease-cache reads during bulk shard creation took over 2 s (#3577).
- A sync no longer counts as durable when it passed only because another sync of the same file
  or directory took the kernel's one-time write error (#3578). On a Raft frame log, a flush whose
  caller stopped waiting keeps its turn until its sync returns. Once a sync of a log's directory
  fails, every later sync of that directory fails too, so a seal, a vote or a commit id is never
  saved on a rename the failed sync may have dropped. A frame log opened again at the same path
  keeps that failure until the directory is removed or moved aside, or the process restarts. A
  log opened again while the old one still syncs the directory waits for those syncs, and the
  old log's syncs still fail with a failure the reopen cleared. A failed directory sync of a
  cache snapshot now poisons the cache shard's log instead of being retried. On a record log
  with background rollover, a flush waits for a running seal's sync of the retired segment and
  for its failure to be recorded. Before this, a power cut could lose
  entries acknowledged under `OnCommit`, or let a node vote twice in one term.
- A Raft frame log keeps a durable mark in `frames.mark` (#3591). A power cut that dropped one
  unsynced page of the newest segment and kept a later one used to stop the next open with
  `FrameChecksum`. Damage past the last sync in the newest segment is now cut as a torn tail.
  Damage before it, or in an older segment, still stops the open. The mark is written after each
  sync returns and moved back, synced, when a truncation cuts below it.
- Closing a Raft frame log now waits for a write already under way (#3594). Before, a
  purge's segment removal that passed its check before the close could still unlink
  segments after the close returned, so a copy, restore or reopen of that directory could
  find segments missing below its purged id. A write that starts after the close finds
  the log closed.
An ack of a record on the group's dead-letter list is now refused with `stale_claim` and the letter stays listed. It used to be answered OK with nothing written, so a later redrive delivered a record the consumer had been told was settled (#3595).
- Acknowledging a group record again after it was already acknowledged ahead of the cursor no longer writes another entry to the group's log (#3616).
- The Raft simulator checks for stale reads again (#3617). The check had not run since the
  hybrid simulator was removed. Each simulator read now passes the broker's read barrier,
  then reads up to the member's read bound, so the history checker runs with `exact_tails`
  on and reports a read that missed an acknowledged record. A test has a cut-off leader skip
  the barrier and checks that its read is reported as stale.
- A retried ack of a redriven record on a Raft shard is answered only once the first ack's entry has applied (#3620). It used to be answered OK as soon as the first ack had settled the record in the leader's memory, so a leader change before that entry committed delivered the record again.
- `stale_claim` is now sent as `fatal` on every path. An ack or nack for an offset the group never handed out was sent as `retry`, although resending it cannot succeed and, once the record goes out again, would settle the new holder's claim. The Rust, Python, TypeScript and C clients already treated it as `fatal`.
- A stale ack of a redriven record is now refused in two more cases (#3653). After a change of leader, a claim restored from a poll that gave up no longer counts as a delivery, so that ack can no longer finish the redrive with no delivery. Memory groups now refuse the ack as well.
- A Raft leader on a disk slower than its writes no longer loses the leadership when a segment rolls, and no publish waits long for a seal. Once half a segment's ceiling overshoot is unsynced and would take over 500 ms to sync, the leader paces its writes before they reach openraft, each drain by its bytes over the rate its syncs measure. Appends at a seal's ceiling wait at most 100 ms in all per seal on a leader and not at all on a follower, then write on, so no Raft core waits long on the disk. New metrics: `felix_storage_raft_log_admit_wait_seconds`, `felix_storage_raft_log_ceiling_passed_total` and `felix_storage_raft_log_ceiling_wait_seconds` (#3666).
- A consumer-group slot created by an ack is stamped from the runtime clock like every other slot, so a simulation whose virtual time runs ahead no longer sees it as idle at birth (#3695).
A simulated run no longer pauses inline appends after a write that was slow on the wall clock, so a seed's schedule does not depend on how loaded the host is (#3695).
- A debug build of the broker no longer panics when a reader asks the Raft frame log for its tail offset while an append is moving the tail. The check compared two separately stored values and tripped on the in-between state, which wedged the shard and hung the coverage run's loadgen tests.
- The Raft frame log's base, tail and tail offset are read as one snapshot, so a restore or a bound lookup that lands during a move can no longer pair one move's base with another's tail and refuse a point the log holds.
- A panic in the Raft state machine's apply or in a log append, truncate or purge now stops the member with a storage failure that the broker reports, instead of leaving the shard waiting forever on a task openraft never joins. The member is not restarted.
- A conditional publish or commit to an in-memory stream is refused before it is dispatched, with the error it always gave. It no longer reaches the shard, where on a standalone broker the dispatch alone opened the stream's memory group (#3780).
- An MQTT QoS 1 message sent through a Raft follower while its leader dies is no
  longer refused `not_owner`. A forward the dead or not yet open leader could not
  take, with nothing written, now waits for the next leader within the forward
  budget, as a group with no leader here already did.

### Performance
- A consumer-group poll on a Raft shard no longer pays a read-index round
  when its group's tracker is current in the term the leader serves. The
  claim entry the poll writes is bound to that term and answered once
  applied, so it already proves the term, as an ack's entries do. The poll
  still waits for the leader to apply every publish it acknowledged before
  the poll, so it hands those records out as before. A poll that would hand
  nothing out still takes the round before it answers empty (#2756).
- A Raft log's replica state is written in place, to one of two slots each in its own block, and the Raft mark log is grown with zeros ahead of its frames. Most of these syncs now flush data only. Before, each one forced an ext4 journal commit that the segment flushes and appends waited behind. The replica file of a Raft log is now version 3, which older builds cannot read.
- A Raft leader keeps up to three appends in flight to a follower whose answers
  run late, instead of one, so a write that arrives while a slow append is out
  no longer waits for it before it is sent. While answers come on time it
  still sends one at a time, which batches better. A follower hands a leader's
  appends to openraft in the order they were sent, and answers reach openraft
  in send order. The peer budgets for Raft appends grow with the window, an
  append past the leader's budget waits for a free slot, and a full budget on
  either broker no longer marks a healthy follower down or hides one that has
  stopped answering.
  `felix_broker_raft_append_ended_behind_ack_total` counts appends sent again
  because one arrived out of order. Modelled in
  `docs/formal/FelixRaftPipeline.tla`.
- Under `periodic` fsync, every log on a broker now flushes on the same ticks instead of on a timer started when it opened, so the fdatasyncs of many shards land together and can share one filesystem journal commit. The loss window is unchanged: a write is flushed within one interval plus the flush itself (#3452).
- A memory group's writes no longer go through openraft (#3482). Once the
  group has formed, the writer's task appends the entries openraft's leader
  would write, at the next indexes, and marks them committed and applied in
  the same step. openraft proposes nothing more for the group, and its log
  refuses openraft's appends, so the two never take the same index. The lease
  is still read when a write is admitted and before it is answered, and a
  group that has begun to close answers nothing. `felix-cluster up` takes
  `--in-memory`, and the performance gate has three in-memory cells,
  `mem-1k-b1`, `mem-1k` and `mem-64k`, which run when named.
- A Raft leader's append that carries only a new commit now goes to the follower at once instead of waiting in a heartbeat batch. A write sent behind it waited out the batch window too, since a follower's answers reach the leader in send order, so with writes spread over many shards a `Quorum` acknowledgement often took about 2 ms longer than it should. Heartbeats are still batched (#3687).

### Documentation
- New `docs/invariants.md`: one row per invariant Felix keeps, with the TLA+ property,
  simulator check, history rule and test that hold it, and a list of the gaps (#2265).
- New "Upgrading to 0.8" page. 0.8 starts fresh: there is no upgrade from 0.7, and the
  page says what a 0.7 data directory gets at start. The pages that still described the
  hybrid engine as live are restated for Raft, and "Failover without the control plane"
  is folded into "Control plane HA" (#2265).
- With `FELIX_ACK_ON_COMMIT=0`, the docs now say that an ack can arrive before
  the record is readable, so a read from that offset right after the ack may not
  find it yet (#3371).

## [0.8.0-preview.2] - 2026-11-30

### Security
- The Linux x86_64 server archive is built reproducibly. The release builds it twice on separate runners and stops if the sha256 differ; [Reproduce a release](https://docs.getfelix.dev/security/reproducible-builds/) shows how to rebuild and compare.
- Control-plane Raft peers now prove which member they are (#2802). **Breaking.**
  Under peer mTLS (`FELIX_RAFT_TLS_CERT`, `_KEY`, `_CA`) each member's leaf
  certificate must carry exactly one URI SAN,
  `felix:principal:raft-member:<cluster_id>:<member_id>`. A vote, append,
  snapshot, forming record or standing `from` that speaks for another member is
  refused with `403`, and a member exits at startup under a certificate naming
  another member or a revoked one. A member also refuses to connect to a peer
  serving a revoked certificate. `FELIX_RAFT_TLS_REVOKED` lists SHA-256
  fingerprints of revoked certificates; after wiping a member, issue a new
  certificate and revoke the old one on every member. With TLS set,
  `FELIX_RAFT_PEER_TOKEN` is optional; the token alone still works, is
  insecure, and logs a startup warning. The peer `propose` route refuses
  `ImportState` (`403`); the operator import is now
  `POST /internal/bootstrap/import-state` on the bootstrap listener (leader
  only, a follower answers `421 not_leader`), and the `waive-lost` peer route
  moved to `POST /internal/bootstrap/raft/waive-lost`. Both take the operator
  token in `X-Felix-Operator-Token`, not the bootstrap token every member
  holds; members get only its digest, `FELIX_OPERATOR_TOKEN_SHA256`, and the
  routes answer `403` without it (Helm: `controlplane.bootstrap.operatorTokenSha256`).
  To upgrade, first reissue every member's certificate with its URI SAN (older
  builds check only the CA and accept it), then roll the new build one member
  at a time, keeping `FELIX_RAFT_PEER_TOKEN` until all members run it. The Helm
  chart now reads one Secret per member, `<secretPrefix>-<member id>`, in place
  of `controlplane.storage.raft.tls.existingSecret`.
- The broker internal port refuses every request before a `Hello` whose node id matches the peer's certificate, and closes the connection. A connection's node id is bound once, and a Raft message sent in another broker's name is refused. A peer holding any certificate from the internal CA could previously act on fences, replication, Raft and forwards without saying which broker it was (#2819).
- A Kafka connection under `FELIX_KAFKA_ANONYMOUS_TENANT` whose client presented a
  certificate now closes at that certificate's `notAfter`, and a request it sends
  after that is refused, as on an authenticated connection. A certificate that has
  already ended or cannot be read is refused. A connection with no certificate is
  unchanged (#2903).
- A broker with a valid internal certificate can no longer take part in a Raft group it is not a member of. Each member refuses a vote, append, snapshot or other Raft message whose sender is not in its own membership, so an outsider cannot take leadership or truncate acknowledged entries. The control plane takes a group's reported voters only from a leader its Raft target names, or, between a set change and its new target, from a broker still in the set. A removed broker can no longer report itself back into the brokers a new copy listens to (metadata level 48).
- An MQTT connection under `FELIX_MQTT_ANONYMOUS_TENANT` whose client
  presented a certificate now closes at that certificate's `notAfter`, and a
  packet it sends after that is refused, as on an authenticated connection. A
  certificate that has already ended or cannot be read is refused at
  `CONNECT`. A connection with no certificate is unchanged (#3192).
- A release broker no longer reads `FELIX_PEER_PARTITION_FILE`, so an environment variable
  can no longer cut it off from its peers (#3386). Peer-partition injection is compiled
  only into debug builds and builds with felix-broker-service's new `fault-injection`
  feature, as the storage and clock faults already were. The cluster harness builds its
  broker with the feature, refuses a partition against a broker that lacks it, and CI
  checks that a broker built without the feature carries none of it.
- `curve25519-dalek` is now 5.1.0, past RUSTSEC-2026-0620 (wrong scalar multiplication results on the AVX-512 backend). Felix builds never enabled that backend, so no release was affected.
- Update `url` to 2.5.9 for RUSTSEC-2026-0592: `Url::origin()` could overflow the stack on nested `blob:` URLs.

### Added
- Raft shards now change their members when a copy has to move. A drained broker's follower copies, and those of a broker gone for `restore_after_millis`, are swapped for another broker one member at a time, and an operator move to a broker outside the set gives it the leader's seat (step `raft_replace`) instead of being refused with `not_a_member`. The group's leader adds the new copy as a learner, waits for it to catch up and changes the voters through joint consensus, handing its leadership on first when its own seat moves. A move outside the set is refused with `member_down` or `set_unsettled` while the group cannot take it, and with `single_member` for a one-member group. The placement step `raft_replace_internal` is now `raft_replace` (#2235). A set change now keeps the shard's Raft target counter (metadata level 50); it used to start again at 1, so the next target was no newer than the group's membership and its leader never acted on it.
- The control plane can start a Raft group's next epoch from a re-form plan in one compare-and-swap write (`StartReformedEpoch`, metadata level 50), refused for another stream incarnation, another epoch or a floor raised since the plan. Re-form plans now cover Raft cache shards, and brokers answer their surveys from the cache store's root (#2978).
- Applying a re-form plan runs a stop round, a compare against the plan the operator read, the epoch write and a start round on the survey channel; a broker stops a copy only when its member does not lead, and syncs `raft-stopped` before it answers.
- `felixctl raft reform apply <plan> [--accept-loss <shard>]` and `POST /v1/raft/reform/plans/{plan_id}/apply` (`node.manage` on `cluster:*`) apply a plan; a request dropped during the epoch write no longer leaves the shard at `writing`. Brokers do not start the new epoch yet, so an applied shard waits at `starting`.
- `felixctl raft reform plan [--scope cluster|node <id>]` prints a read-only re-form plan for Raft groups that lost their majority: per shard the copy a re-form would start from, the new voters, and whether acknowledged records could be lost. The control plane's metadata Raft leader holds the plan (`POST /v1/raft/reform/plans`, `GET /v1/raft/reform/plans/{id}`) and surveys the brokers, which answer with their node credential. Nothing is written. Brokers now also send the group epoch with a Raft copy id report (#2882).
- A cluster test cuts the power of a relaxed Raft leader and one follower while the third broker, killed with its page cache, holds every acknowledged record. The re-form must lose none of them, serve each at its offset, and give out no offset again (#2250).
- `felixctl raft reform plan --restore-point FILE` re-forms each Raft shard from a backup point: a shard whose base does not end at the point's offset, or that the point does not name at its incarnation, is blocked with the reason, and the next epoch starts at least an offset gap past the point (2^40 by default, `--offset-gap N`, below 2^32 only with `--accept-short-gap`), so offsets acknowledged after the point are not given out again. `POST /v1/raft/reform/plans` takes the same as `restore`.
- `felix-broker restore-point` saves a Raft copy's point as committed, so a copy whose saved commit was behind the point re-forms there, and refuses a copy whose record below the point is of another term than the point records (`end_term`, written by `felixctl backup-point`).
- The control plane keeps each Raft shard's epoch seed and re-form bases on the shard record (metadata level 47), so a re-form plan for a group whose brokers are all alive and readable needs no accepted loss, and refuses a Raft copy id reported from another group epoch.
- The Raft parity matrix gains `rf3-idle-tput`, the batched RF 3 throughput cell with `IDLE_GROUPS` (2000) idle groups on the same brokers, created in bounded batches that must have leaders before the window opens, so idle groups costing the busy shards CPU or throughput fail the gate (#2331).
- The peer handshake now states which Raft message layouts a broker reads (`RAFT_LAYOUTS`)
  (#2551). A sender whose layout the peer does not read refuses before sending any Raft
  message, with a reason naming both, a warning log and
  `felix_broker_raft_peer_refusals_total{reason="layout"}`, instead of reading as a plain
  unreachable peer. A peer that states no layouts is read as layout 6.
- A Raft shard takes a conditional publish of several records (#2751). It is written whole at the expected offset or refused whole, readers never see part of it, and a refused batch consumes one offset per record. A cluster takes such a batch once its fleet finalizes `raft_conditional_batches`, which a new cluster does at once; a lone broker takes it from the start. Storage format v9 gains the conditional piece record (Raft entry tag 10) for it, and `log::conditional` reads such a log so a batch is seen whole or not at all.
- A keyed cache watch is served on a Raft cache shard, by any member that knows its leader, and keeps going across a leader change. A resume from below the member's applied edge is answered with `resnapshot`; a snapshot install or a member with no leader ends the watch as `cache_watch_lagged` (#2792).
- `FELIX_SHARD_RAFT_CACHE_SNAPSHOT_EVERY` and `FELIX_SHARD_RAFT_CACHE_LOG_KEEP` set how often a Raft cache shard snapshots its state and how many entries it keeps under the snapshot (16384 and 1024 by default). A member sent its leader's snapshot counts `felix_broker_raft_snapshots_installed_total{kind}`. A cluster test now shows a cache member that missed more than the kept entries catching up by snapshot and serving the values and counter the group acknowledged (#2793).
- A felix-cluster test now checks that an entry put with a TTL on a Raft cache
  shard expires on the leader that takes over after a failover and is never
  read after its expiry (#2793).
- Each release now publishes `felix-<tag>-linux-aarch64.tar.gz` with `felix-broker`
  and `felix-controlplane`, built on a native Arm runner and covered by `SHA256SUMS` (#2797).
- A new RBAC action, `stream.create`, over a stream object, lets a principal create the streams it covers and nothing else: it cannot read, list, change, delete or trim them, and a create that sets a `mount` still needs `stream.manage`. It works for `POST .../streams` and the stream items of `POST .../resources`, and is never put in a broker token. Upgrade every control-plane member before writing a `stream.create` policy (#2805).
- The control plane keeps an audit log of who changed what (#2806). Every
  write on its API and bootstrap listener, and every refused request, is
  recorded with the verified subject, credential kind, source address, route
  and status, never a token or body. Records are committed through the
  metadata Raft log (metadata level 49), so one member cannot rewrite them;
  every member keeps the newest 10,000 and logs each at target `felix_audit`.
  Read them with `GET /v1/audit` (needs `audit.view:cluster:*`) or
  `felixctl audit ls [--follow] [--json]`. Records not committed are counted in
  `felix_audit_records_dropped_total`.
- The simulator's Raft groups run four power-loss modes (`raft-power-loss`, `raft-relaxed-power-loss`, `raft-majority-cut`, `raft-majority-cut-relaxed`), the Raft twins of the hybrid's disk nemeses, and the nightly sweep runs them as the `raft-disks` group (#2954).
- A replication factor 1 Raft shard in a cluster re-forms itself after a relaxed crash rotated its only copy, with no operator command. The broker plans and stops the copy, the control plane records the next epoch in one checked command (`POST /v1/nodes/{node_id}/reform/alone`, metadata level 55, fleet feature `raft_alone_reform`, which a new cluster finalizes), and the copy starts from the recorded seed. Every synced record is kept and offsets start above every offset given out before. `OnCommit` never takes the path, a group that is not alone on its broker is refused, a directory restored from before an earlier re-form is not stopped or started, and until the fleet finalizes the feature the shard stays not ready for an operator's re-form (#3001).
- A cache watch resuming on a Raft cache shard is now replayed the changes it missed, deletes included, as on the hybrid engine, rather than answered with `resnapshot` and every key's current value. A member keeps its latest applied changes while it serves a watch of the shard and for five minutes after (up to 4096, or 1 MiB, per shard); a resume on a member that kept nothing for the shard, from before the oldest kept change, or past a snapshot install or a restart still resnapshots (#3006).
- An operator can move an RF 1 Raft shard to another broker; it used to be refused with `single_member`. The move grows the set to the leader and the destination, and once the group's leader reports the destination's copy voting, placement shrinks the set to the destination and names it leader (#3012). The old copy keeps its directory, as for other removed copies. A move whose destination is lost, draining or moved back before it votes is undone (`raft_move_undone`); one whose voting destination is down waits, and says so, for it or a re-form.
- Raft: `POST /v1/placement/abandon` gives up the log of a Raft shard whose every copy is gone. It is one `AbandonRaftEpoch` command (metadata level 56), refused until every broker placed in the group epoch is declared dead in the store and the fleet finalizes `raft_abandon`, and refused until the restore time line is a full 2^32 gap above the offset floor and every earlier epoch's first index (about four and a half minutes after that epoch began; the control-plane clocks must agree within about four minutes). The new leader starts the shard empty at a recorded first index above every offset the lost group gave out; no broker forms a group past epoch 0 from index 0. (#3096)
- `Client::publish_resends()` counts plain publishes sent again after a refusal
  that applied nothing (#3161).
- `demos/failover`: a one-command, three-broker failover demo (`./run.sh up`) with an independent checker that reads the stream back and reports gaps, duplicates and writes in doubt, plus the page "See failover on your laptop".

### Changed
- Breaking: Raft is the default shard engine (#2167). With `FELIX_SHARD_ENGINE` unset, a
  control plane forms new clusters for Raft, and a broker with a node id, the
  broker-internal listener and durable storage runs its durable stream shards on Raft.
  The release build includes the engine (the `raft` cargo feature of
  `felix-broker-service` is on by default). A broker with a node id that cannot run
  Raft (no internal listener, no durable storage, or a build without the feature)
  refuses to start and names what is missing, and every registering broker is
  compared with the control plane's engine, with or without durable storage. A
  standalone broker (no node id) keeps its durable streams on the hybrid path and
  logs a warning until the hybrid is removed.
- The cluster test suites run on Raft (`FELIX_TEST_SHARD_ENGINE=hybrid` is refused), and the Raft cluster jobs gate a merge. `docs/hybrid-retirement.md` records the order.
- The replication engine trait, the write fence and the shard lifecycle lose what only the
  hybrid used (#2261). `Engine` no longer has `appended`, `committed_bound`, the cache and
  counter waits, `read_skips_lease` or `await_readable`; `committed_bound` and
  `CommittedReads` moved to the broker service's `StreamEngine`. The lifecycle has no
  `Fencing` phase, so the `felix_broker_shard_phase` gauge no longer reports a `fencing` series,
  and `shard_inspect` never answers `fencing`. An interim routing publish no longer copies
  the assignment map under the lifecycle lock (#2133). No behaviour changes otherwise.
- Code the hybrid's removal left without a caller is gone too: `serving::direct_cache`,
  the `StreamLog` ballot and replica-set wrappers (`accept_set*`, `accept_generation_on_set`,
  `give_up_generation`, `admit_member` and the rest), `Broker::copy_on_disk`,
  `note_replicated_commit`, `shard_log_at` and the `mark_*_for` helpers,
  `ConsumerGroups::adopt`, `ShardRouter::replica_role` with `ReplicaRole`, and the confirmed
  assignment reads on `ControlPlaneLink`.
- A Raft shard whose copy on a broker is stopped by a storage error, such as a
  failed fsync, no longer takes the whole broker out of `/ready`: only that
  copy stops, and the broker's other shards keep serving. The broker counts
  such copies in `felix_broker_raft_shards_stopped_on_storage_error`,
  `shard_inspect` shows the term and the error under `raft.stopped`, and a
  publish or subscribe for the shard on that broker is refused as `not_ready`
  with "this broker's copy of the shard was stopped by a storage error"
  instead of "still opening the shard". The refusal does not carry the
  storage error, which can name the broker's data paths; the broker log and
  `shard_inspect` do. A poisoned hybrid log and a failed node record still
  fail `/ready` (#2300).
- Formal model: the vouch-gate witness for re-form (`FelixRaftWrittenCommitsReformJointDeadOneSetDirected`) is a directed configuration that reaches its violation in seconds, replacing a nightly random walk. The two six-hour joint re-form checks run on the nightly schedule only (#2689).
- Readers of a Raft shard never see part of a multi-record conditional batch
  (#2751). The read bound stays at a batch's first record until the batch is
  whole, a batch a leader change cut is skipped like blank entries and counted
  as skipped in the next record, and a blanked batch releases all its offsets.
  Multi-record conditional batches stay behind their fleet gate.
- After `POST /v1/tenants/{tenant_id}/refresh-tokens/revoke`, `/token/exchange`
  answers `401` for an IdP token of that principal whose `iat` is at or before
  the revocation plus the 60 s IdP clock skew. Before, such a token still
  exchanged for the rest of its lifetime and started a new 30-day refresh
  chain. To exchange again the client needs an IdP token issued more than
  60 s after the revocation. A revocation from an RBAC removal or an issuer
  change does not refuse IdP tokens: exchange still waits out the second and
  mints with the current rules. Under Raft this needs every member at
  metadata version 53; below it the revoke works as before. The revoke now
  records the cutoff before it ends the principal's refresh chains, and an
  exchange that stored a chain while a revocation landed ends it and answers
  `401` (#2839).
- On a Raft shard, plain publishes already queued on a shard's publish lane
  are proposed together as one batch, as the hybrid engine's claim does: one
  proposal, one openraft write, one commit wait and one delivery for up to 64
  publishes or 1 MiB. Each publish still gets its own offsets and its own
  answer. A lone publish waits for nothing more. If a leader change cuts a
  merged batch partway, every publish in it is answered as outcome unknown.
  A merged batch arms no answer timer only when every publish in it is a QUIC
  ack its control stream times out; otherwise it keeps one timer for all of
  them (#2936).
- `shard_inspect` answers carry the broker's Raft member (`raft`: role, term, leader, last index,
  commit index) when it holds one. The cluster test harness uses it to wait for a shard's own
  Raft leader and a caught-up majority (#2982).
- A standalone broker (no `FELIX_NODE_ID`) with durable storage now runs each durable
  stream and cache shard as a Raft group of one voter, with no peer, internal listener or
  control plane, instead of the hybrid path (#2986). It is its own fleet, so every Raft
  feature is on from the start. `FELIX_SHARD_ENGINE=hybrid` still selects the hybrid
  (deprecated), and `FELIX_SHARD_ENGINE=raft` without durable storage is refused.
  `compose.yaml` runs its broker this way.
  A standalone data directory the hybrid engine wrote is refused at startup, naming
  `FELIX_SHARD_ENGINE=hybrid` as the way to keep serving it; 0.8 does not migrate it.
  After a machine crash under `Periodic` or `None` fsync, which rotates the storage id, each
  of a standalone broker's Raft groups re-forms itself from its own copy and keeps serving:
  it keeps every record that reached the disk and gives out no offset twice. A clean stop,
  an `OnCommit` crash or a `storage-id` deleted by hand does not re-form. A restored data
  directory re-forms after `felix-broker rotate-storage-id` (#3048).
- The instructions-per-message gate measures each cell on a broker of its own and has a new baseline for the durable Raft broker.
- The instructions-per-message gate now measures a durable Raft broker (periodic fsync) instead of an in-memory stream, and has a new baseline.
- A broker that runs its shards on Raft and has `FELIX_DURABLE_STORAGE_DIR` set refuses to start
  if its cache store keeps no logs, naming the setting (#3064). A Raft cluster has no in-memory
  cache; a broker with no disk is not affected.
- A broker that runs Raft serves in-memory stream shards on a path of their own,
  with no hybrid lifecycle, promote fence or replication pass. They behave as
  before: one owner placed by the control plane, acknowledged on enqueue,
  refused once the owner's lease lapses, and empty on a new owner (#3065).
- The control plane places an in-memory (`durable: false`) stream's shard with
  a placement step of its own: one owner and no followers, whatever its
  `replication_factor`, kept while the owner is live and placed again in the
  same pass when it is lost, draining, internal or outside the stream's region,
  at a new generation as before. Balancing no longer moves these shards, and an
  operator move is one write answered with step `owner_replaced` (#3066).
- A broker with a node id and no `FELIX_DURABLE_STORAGE_DIR` now joins a Raft
  cluster instead of refusing to start. It runs no Raft group and registers
  the node label `felix.dev/node-storage=none`. The control plane gives it only
  in-memory stream shards: no durable stream's or cache's shard is placed or
  moved there, one already there is moved off, and an operator move there is
  refused with `no_durable_storage`. The registration needs every
  control-plane member at metadata level 54, and the broker refuses a control
  plane that predates it. A cache request through it goes to the cache's Raft
  group (#3067). The same placement rules apply under the hybrid engine, so
  a hybrid broker without storage no longer holds cache shards, and a cluster
  of only such brokers places no cache.
- Built with Rust 1.100.0; the minimum supported Rust version stays 1.97.
- `ReconnectPolicy::max_backoff` now caps the wait a broker asks for too (#3161).
  A refusal whose `retry_after_ms` is above `max_backoff`, such as a tenant far
  over its publish quota, is returned to the caller at once with `retry_after_ms`
  in its detail instead of being slept on. This holds for every retrying call:
  plain, at-least-once and idempotent publish, batch and subscribe. A publish
  that runs out of attempts returns the last refusal wrapped in "gave up after N
  attempt(s) over T"; the `BrokerError` is still there to `downcast_ref`.
- A Raft log saves its committed index behind the commit under every fsync mode, not
  only `on_commit`, so a group no longer waits on a replica-state write (a create, two
  fsyncs and a rename) before it applies, once a second per committing log (#3222).
- A Raft follower with no subscriber on a shard no longer reads back from
  its log every record it commits. It moves the stream to the commit and
  leaves the replay ring empty; a subscriber that joins later reads what
  lies below its join from the log, as after a restart (#3223).
- A plain publish to a Raft shard that a QUIC client waits on an ack for arms
  no timer of its own (#3225). Its quorum wait is timed out by the control
  stream's ack sweep, at the same `FELIX_PUBLISH_QUORUM_TIMEOUT_MS` and with
  the same `quorum_timeout` answer, and the commit wait behind its delivery
  has no deadline. Each was one timer armed and dropped per publish.
- Faster: on a broker that commits on a written majority (`periodic` or `none` fsync), a Raft
  log's flushed position is raised by the fsync that covers an entry instead of by a flush task
  each append woke, so an append no longer wakes another task (#3228). What openraft is told,
  and when, is unchanged.
- The broker-to-broker peer pool no longer allocates a key string on every request (#3229). A pooled peer is found by a borrowed lookup, and the key is built only when a peer is first seen.
- A publish to a Raft shard looks its shard's group up once instead of at
  every step (#3233). Each lookup is a read lock and a hash of the shard
  key. From the QUIC publish lane to its commit a publish did eight and now
  does two: the publish itself and the broker's read bound before it
  releases the batch. The control stream's check that the shard is on Raft
  is one more, as before. A publish also no longer copies the shard key for
  its answer, copies its publisher into a batch of one, or allocates a
  shared tally to answer a batch of one record. A publish that found a
  group which then closed or was replaced is refused as one that found no
  group.
- A Raft group's membership works out each member's role and voter flags once,
  when the membership is built, instead of on each of the several times openraft
  asks for every append (#3246). A lone write on a three-member group did about
  22 of these derivations on the leader and 39 on each follower; it now does none.
- The control plane's API has a 0.8 baseline, with no fallbacks for a broker or
  caller from before it (#3362). `FELIX_CONTROLPLANE_ACCEPT_BROKER_AUDIENCE`,
  `FELIX_CONTROLPLANE_LEGACY_UNSCOPED_GROUPS` and
  `FELIX_CONTROLPLANE_DELEGATE_UNBOUND_TOKENS` are retired: set, each is reported
  at start and changes nothing, and the secure behaviour it relaxed always
  applies. A registration answer no longer carries `storage_placement`, and a
  broker without durable storage no longer checks for it.
- A long-poll on `/v1/shard-assignments/changes` is woken by the store when a
  change is recorded, a Raft apply included, instead of re-reading the store
  every 50 ms (#3362).
- 0.8 has a baseline feature set and no fallbacks for peers without it (#3362). A 0.7 client cannot connect to a 0.8 broker: the broker refuses an `auth` that does not offer every baseline flag and feature with the new `below_baseline` error code, and never answers with a plain `ok`. A 0.8 client refuses an `auth_ok` that lacks the broker baseline, so it will not connect to a 0.7-era broker. Error codes, ack offsets and detail, the shard-moved and stream-deleted frames, and `not_leader` redirects are always sent, the Rust client no longer falls back to JSON for acked, keyed or idempotent publishes, and a plain publish on a pipelining stream is answered on completion. Alpha: there are no shims, and the bit lists are in `docs/protocol.md` under "0.8 baseline".
- A publish on a Raft leader is answered before its batch is fanned out, and the next batch
  no longer waits for that fanout either. Ack latency stops growing with the number of
  subscribers. Batches still reach every subscriber in offset order through the stream's
  commit hold, and a reader that starts at the answered offset still gets the record. The
  fanout also yields to the runtime every 64 subscribers. A stream's hold of batches still
  going out is capped at 1024 batches or 64 MiB, past which publishers wait, so a slow
  fanout slows publishers instead of growing memory (#3449).
- Breaking: `felix-loadgen --scenario ingest` publishes through the shared cluster client by
  default, so each shard's records go straight to its leader. The old plain per-broker
  connections, whose batches a non-owner forwards, are now `--no-cluster`. `--cluster` is still
  accepted and does nothing.
- openraft is 0.10.2, for its idle-member memory fixes: no runtime-stats
  histograms when the feature is off (openraft#2487, #2467), engine and
  responder queues that start empty (#2440), and smaller channel blocks
  (#2493, #2494, #2495). An idle 1,500-shard broker drops from about 897 to
  664 MB.
- `GroupRuntime::handle`, which skipped the Raft sender checks, is now
  `GroupRuntime::handle_unchecked` behind the `testing` feature. Peer messages
  reach a member only through the internal listener, which checks every one.

### Removed
- Breaking: Raft is the only shard engine at run time (#2259). A broker or control plane
  started with `FELIX_SHARD_ENGINE=hybrid`, or any value other than `raft`, refuses to
  start and says so; `raft` or unset start as before. No broker starts the hybrid's replication driver, suspicion heartbeat,
  election driver or promotion fence. A broker built without the `raft` feature refuses
  to start unless it is standalone with no durable storage.
- Retired with the hybrid, reported at start by name and otherwise ignored (the one
  exception is `FELIX_SHARD_ENGINE`, which is refused as above unless it is `raft`):
  `FELIX_SHARD_ENGINE`, `FELIX_INTERNAL_ELECTION`, `FELIX_INTERNAL_FENCE`,
  `FELIX_UNIFIED_FENCE`, `FELIX_ELECTION_DEFER_FOR_MS`, `FELIX_LEADER_SUSPECT_AFTER_MS`,
  `FELIX_SHARD_SUSPECT_AFTER_MS`, `FELIX_SHARD_FENCE_TIMEOUT_MS`,
  `FELIX_SHARD_PENDING_SET_TIMEOUT_MS`, `FELIX_SHARD_ELECTION_HOLD_MS`,
  `FELIX_SHARD_STUCK_LEADER_MS` and `FELIX_SHARD_MOVE_FENCE_MAX_LAG_RECORDS`.
- The history campaign has one mode: `FELIX_HISTORY_MODE` and the `lease` and
  `lease-free` modes are gone. The hybrid's cluster jobs, nightly simulator modes and
  `perf-raft-rf3.yml` are dropped.
- `FELIX_UNIFIED_FENCE` is retired and the unified fence is always on: a broker restarted
  while the control plane is down waits for it before voting, even when it starts from its
  control-plane view with `FELIX_START_WITHOUT_CONTROLPLANE`.
- The hybrid shard engine's code is deleted from `felix-replication` and the broker
  service (#2260): its replication driver, quorum marks, replica reports, promotion and
  joint fences, elections and the simulator's hybrid clusters. Nothing ran it since
  #2259.
- Breaking for dashboards: these broker metrics are gone, since only the hybrid fed
  them: `felix_broker_replication_lag_records`, `_replication_halted`,
  `_replication_rebuilding`, `_replication_rebuilds_total`, `_replication_shipped_total`,
  `_replication_scans_total`, `_replication_passes_waiting`,
  `_replication_slot_wait_seconds`, `_replication_drain_withheld_total`,
  `_replication_move_throttled_bytes_total`, `_replicated_total`,
  `_replica_reports_per_request`, `_quorum_marks_withheld_total`,
  `_publish_quorum_failed_total`, `_publish_quorum_wait_seconds`,
  `_promotions_opened_total`, `_promotion_truncated_total`, `_fence_set_unknown_total`,
  `_fence_refused_ids_beyond_two_total` and `_shard_confirmed_reads_total`. The shipped
  Grafana dashboard shows the `felix_broker_raft_*` metrics in their place, and the
  alert rules `FelixReplicationHalted` and `FelixQuorumPublishTimeouts` are replaced by
  `FelixRaftShardStopped`.
- A cache watch that asks for both `retained` and `from_offset` is refused as invalid on
  every broker, before routing.
- Placement no longer has a hybrid path (#2262). Every durable shard with an assignment
  is placed by its Raft group's rules: no promotion on replica reports, no stage, fence or
  cut-over, no restores, trims, pending sets, seat fences or stuck-leader renames. A
  shard's learners and voters are read from the voters its group's leader reports, so a
  counted copy is never dropped as staged (#1615).
- The control plane keeps no replica reports. The `record_replica_report` metadata
  command is retired and its op stays reserved: a member that meets it in its log answers
  it as unsupported. Snapshots no longer carry `replica_reports`.
- Breaking: the config file keys `shard_move_fence_max_lag_records`,
  `shard_fence_timeout_ms`, `shard_pending_set_timeout_ms` and `shard_stuck_leader_ms` are
  retired. A file that sets one still loads, and each is logged once at start as retired.
- Breaking: the move limits are retired with the copies they paced:
  `FELIX_SHARD_MOVES_MAX_CONCURRENT`, `FELIX_SHARD_MOVES_MAX_PER_NODE`,
  `FELIX_SHARD_MOVE_TIMEOUT_MS` and `FELIX_SHARD_RESTORE_STALL_MS`, and the config file
  keys `max_concurrent_shard_moves`, `max_shard_moves_per_node`, `shard_move_timeout_ms`
  and `shard_restore_stall_ms`. Each is still accepted, logged at start as retired, and
  has no effect. No Raft placement path read them.
- Breaking: the `felix_shard_move_fence_seconds`, `felix_shard_move_duration_seconds` and
  `felix_shard_replicas_halted` metrics are gone. Each timed or counted a hybrid move step
  and never moved on Raft. `felix_shard_move_steps_total` loses every hybrid `step` value.
- Breaking: `GET /v1/placement/replication` no longer returns `halted` or `restoring`, and
  `GET /v1/shard-moves` no longer returns `lag_records`, `caught_up` or `drained`. Each was
  read from a replica report. `DELETE /v1/shard-moves/{tenant}/{namespace}/{name}/{shard}` answers `not_moving` for
  every shard, since no Raft or in-memory move is left in flight to take back, and
  `abandon` answers `not_stranded` for a shard that is not on Raft.
- Breaking: the control plane no longer serves `GET` or `POST
  /v1/shard-assignments/confirmed` (#2262). Only the hybrid's brokers asked it, before
  they voted for a leader. A Raft group elects its own leader from its own log.
- The control plane keeps no leader suspicions. A heartbeat's `suspects` list is no
  longer read, and placement no longer fails a shard over on its followers' word. The
  `shard_election_hold_ms` config key is retired: still accepted, reported at start, and
  without effect.
- Breaking: `POST /v1/nodes/{node_id}/replica-status` is gone, with the
  `felix_replica_status_rejected_total` metric. Only the hybrid's leaders reported
  there; a Raft group reports through `raft-floors` and `raft-copy-id`.
- The control plane no longer adopts a leader its replicas elected. The
  `adopt_elected_leader` metadata command is retired and its op stays reserved: a
  member that meets it in its log answers it as unsupported.
- Deleted the hybrid engine's TLA+ models: `FelixShard`'s configurations, `FelixShardUnified`, `FelixShardFigure8`, the two walk replays, and the nightly and per-push walks over them (#2265). `FelixShard.tla` stays only as the base of `FelixShardReads` and `FelixShardSessions`. The spec pairing check no longer lists hybrid-only paths.

### Fixed
- A cluster whose streams or caches are created before its first broker registers, as a
  seed job does, is new again: the first registration finalizes the new-cluster fleet
  features, so atomic commits work and Raft members open with `raft_written_commit` on
  instead of fsyncing every commit until they restart (#1774). A cluster that placed a
  shard on a broker, or was restored from a backup, still leaves finalizing to the
  operator.
- A Raft cache shard's values and counters are bounded below the 1 GiB snapshot a member
  takes, so a member behind the purge or a new member can always catch up. A put or
  counter add past the bound is refused with `limit_exceeded` and `detail.reason` =
  `cache_full`; nothing is written, a retry gets the same answer, and deletes and expiries
  always apply and free the values' bytes. Counters' bytes are never freed, since no
  command removes a counter yet (#3243). A leader no longer sends a snapshot over the cap: it counts
  `felix_broker_raft_snapshot_unsendable_total` and logs the group and member (#2460).
- Every log directory is now locked while anything writes in it, not only
  while a Raft log is open. Stream, cache, counter and dead-letter logs, every
  `felix-log-tool` mode, `felix-broker restore-point`, a Raft copy's open,
  stop, re-form start and group-of-one re-form, the switch of a stream from
  the hybrid engine to a Raft voter, the claim that marks a directory as a
  Raft member's, and the write of a fresh epoch take an exclusive `flock` on
  the directory before their first check and keep it until their last write.
  A second broker on the same data directory, or the log tool on a directory
  a broker holds, is refused with an error naming the directory instead of
  repairing a tail that is still being written. Two brokers are caught at
  each log as it opens, not at startup, and the data directory's own files
  (the run record, the storage id and the marks) are not locked, so a second
  broker may write its run record and rotate the storage id under the first
  before a log refuses it (#3250). A close or a shutdown of a log lets go
  of the lock before it returns, so a broker stopped in the same process
  can be started again at once. The lock goes with the process, so a crash
  leaves nothing to clean up (#2488).
- Behaviour change: a broker whose data directory is on a filesystem that
  cannot lock a directory, such as NFS on Linux, no longer starts. It checks
  the lock at startup, before it is ready, and the error names the directory
  and says to keep it on a local disk.
- A flush through io_uring (`FELIX_STORAGE_IO_URING=1`) whose caller stopped
  waiting now still poisons the log when its fsync fails (#2492). Before, the
  failure was only recorded by the caller, so a dropped flush could leave the
  log taking appends on top of a failed sync. A log also no longer has two
  fsyncs in the ring at once, so a later one that succeeds cannot acknowledge
  records an earlier failed one lost. A dropped `roll_now` likewise no longer
  leaves the roll slot taken.
- A control-plane member that becomes the metadata Raft leader no longer
  answers heartbeats, expiry sweeps or placement-lease requests until it has
  applied its term's blank entry (#2496). Before, a leader restarted with
  committed entries it had not applied yet could hand the placement lease to a
  second holder, or expire a node, on that older state.
- The cluster harness starts a restarted broker again when it loses a port to another process, on every restart path, instead of failing the test with "bind broker-internal listener".
- A wiped data directory's new storage id, or one written in place of a corrupt id file, keeps its readmission credit across a clean restart once the run that wrote it has made a dated registration. The start records the new id in `minted-id`, that run's registration binds the record, and later starts credit it while the control plane names the id and the node has registered only from this directory since. A run that stops before its first dated registration loses the credit, which costs a readmission only (#2552).
- After a control-plane restore of a backup older than a broker's last registration, the
  heartbeat answer now carries `register_again: true` and the broker registers again on its
  own, keeping its lease, so its placement acknowledgements and Raft copy ids count without
  a restart (#2604). A broker offers this by sending `registered_at_millis` in its
  heartbeat; an older broker gets the same answer as before.
- A new Raft shard leader no longer waits up to a full assignment-feed long
  poll (about 20 s) for its target (#2679). A long poll held from before the
  term could not tell the target, so a membership change in flight sat until
  it timed out. The new term now asks the watch for a fresh view at once.
- A Raft copy with no `raft-epoch` file in a group past epoch 0 (a learner
  placed fresh, or a directory restored from an older backup) no longer
  reports its offset floor at epoch 0 or its copy id (#2690). The floor
  report was refused and retried forever, stalling the group's floor, and the
  copy id would have let the copy become a voter at an epoch it cannot prove.
- A kept shard copy that reclaim holds is now logged with two reservations,
  its own `raft-reserved` and the current copy's, and a damaged file shows as
  `unreadable` (#2744). Before, a copy held for its reservation was not logged
  at all, so the recovery step for a damaged kept `raft-reserved` could not be
  checked. That step in `docs/storage-format.md` now says to delete the damaged
  file only when the current value is at or above the kept one, and to start
  the copy over otherwise.
- A consumer-group ack, nack, dead letter or extension naming an offset that holds a log entry rather than a record (a group entry on a Raft shard, a generation start, a trim record, a piece of a cut batch) is refused with `invalid_request` as never handed out. It used to be answered `ok` once a poll had passed over that offset, or `stale_claim` before.
- A Raft shard's group can no longer form twice when placement moves before
  the group first forms (#2794). The control plane now refuses to change a
  shard's set once it has stored a target, until a leader of the group sends
  it a floor report from the record's reform epoch, so a broker with a stale view of placement and one with
  a fresh view form the same set. Placement shows such a shard as waiting for
  its group to form. On from control-plane metadata level 45.
  Brokers send the floor of every group they lead and the shard feed does
  not yet show marked formed again every 30 s, so an idle group gets its
  mark without a publish. The feed carries the mark as an optional
  `raft_formed` field.
- The control plane's Raft and bootstrap listeners, and the Raft peer client, re-read their certificate, key and CA every 30 s, so short-lived certificates renew without a restart. A rotated certificate on any listener must be valid now, and on the control plane must keep every name the old one had; a broker internal one must verify against `FELIX_INTERNAL_TLS_CA`, and a Raft one against the cluster CA, name the same member and not be revoked. One that fails is refused and the current one kept, as is a Raft CA bundle that verifies neither the member's certificate nor the one waiting on disk. The API listener's client CA reloads too. A Raft peer connection now closes at its client certificate's `notAfter`. New `FELIX_RAFT_TLS_REVOKED_FILE` holds revoked member fingerprints and is re-read with the certificates; a deliberate clear needs the line `# felix: none`.
- Streams and connections no longer outlive their credentials (#2817). Every
  stream a token opened ends at the token's `exp` (plus its 60 s leeway) with
  code `revoked`, as lease-token streams already did. A QUIC client
  connection closes at its client certificate's `notAfter` (close code `2`,
  `credential expired`), and streams on it end then too. Internal
  broker-to-broker connections close when either side's certificate expires,
  each up to 30 s early so they do not all drop together. Kafka connections
  close at the credential's end even when idle. A certificate chain is bounded
  by its leaf and the intermediates on its verified path, never the CA.
  Clients refresh their token or certificate and reconnect.
- Metadata Raft: a wiped member's floor now takes the term a withheld peer follows. Before, under a `waive-lost` waiver after two wipes in three, the floor could come from a deposed leader alone, and that leader could then acknowledge a write the next leader dropped. A withheld member reports its term in a new `standing` field, `withheld_term`; past the failure tolerance, a withheld peer on an older build that does not report it is waited on (#2824).
- On a Raft cluster, placement and operator moves treat a cache shard as a Raft
  group: a drain or rebalance renames its leader to another member instead of
  staging a hybrid move the group never acts on (#2834).
- A Raft shard whose member set already includes a broker later marked internal now has that follower replaced by a live broker through the group's membership change, instead of keeping it. With no replacement the set stays, the shard waits, and `felix_shards_on_internal_nodes` counts it (#2842).
- An idempotent producer told to follow a leader that had just died dialled it once per producer, one after another, and each dial waited out a full handshake. The dials now share one failure and give up after two seconds, so producers resume sooner after a failover without the control plane (#2871).
- A metadata Raft leader no longer judges a join, whether to feed a member,
  or the level it settles a proposal at, by a join floor older than its
  committed log (#2878). Before, a newly elected leader that had not yet
  applied the entry raising the floor, or any leader reading a floor raised
  earlier in the same term, could add a member below it, send it entries it
  cannot apply, or write a command at a level below what the log needs. A
  follower whose own lagging floor would decide the level now asks the leader
  for it, so it no longer strips storage ids or learners the group can store.
  A leader that cannot confirm its term in time now answers a retryable 503
  `unavailable` instead of settling on a stale level.
- A metadata Raft leader that loses its term while judging a heartbeat, an
  expiry sweep or a placement-lease request no longer acts on that judgement
  (#2881). Before, a deposed leader forwarded its `ExpireNodes` or
  `TakePlacementLease` to the new leader, which committed it without having
  seen what it was judged from, so it could expire a live node or give the
  placement lease a second holder. Such a request now answers "not leader" and
  the caller asks again.
  A member still on an older build can forward these until it is upgraded.
- A Raft copy placed fresh into a group past its first epoch takes the group epoch from the control plane's record before its member opens, so it can be promoted to voter. A directory holding any log entry, vote or reservation, or stopped by a re-form, is refused and never votes. A shard restored from an export reads its epoch from its recorded re-form bases instead of as epoch 0.
- A Raft control plane no longer hands the placement lease to a second
  holder while the first one's lease runs (#2886). When the metadata leader
  declined soft state, because a member had not reported its level since the
  leader started, the asking instance proposed the take itself and the log
  applied it without checking expiry. The leader now judges the lease at
  every level, and no instance proposes the take on its own.
- A Raft follower that voted for a leader whose appends never reached it no longer drops its pre-vote round on that leader's refusal. The refusal named the leader's vote committed, which openraft ranked above the follower's own copy of it, so a leader that answered pre-votes but delivered no append could keep its group from electing a successor (#2889).
- Raft members held after a restart no longer all stand the moment the hold
  ends (#2895). Each waits past the hold by its own jitter, so a group whose
  leader did not come back elects one in a single round instead of splitting
  its votes.
- A formed Raft group's set now changes only by steps its reported voters keep
  a majority of. A chain of one-member swaps that the group never applied
  could end on brokers it never reached, which then formed a second group for
  the shard. A leader's floor report carries the group's committed voters, and
  the control plane refuses a set change those voters do not hold a majority
  of. A voter counts only under the copy id it was reported with, so a voter
  whose copy was wiped counts for nothing, and the same check holds the new
  set's target. Voters count only from a leader in the stored target. A
  replication factor 1 Raft shard's set does not move: to put it on another
  broker, delete and recreate the stream (a hand-off is #2916). A shard can be
  re-formed once until #2250. Needs metadata level 46. Until the finalize to level 46, formed Raft groups' sets do not move, so
  placement replacements and drains of Raft shards wait for it.
- A Raft peer TLS reload now swaps the CA bundle, the server verifier and the
  member's certificate as one value, after checking them against each other
  (#2940). Before, a new-root-only bundle was stored first and put back if the
  leaf waiting beside it was refused, so for that moment the member trusted
  the new root while presenting the old leaf, and a connection a peer opened
  under the new root stayed up after the bundle was put back. A refused
  rotation now stores nothing, so no handshake sees material that was refused
  or not yet fully checked. A handshake in flight while a rotation is
  committed may still present the previous certificate and verify with the
  new CA, which costs at most that one handshake.
- Raft sim seeds isolate a leader once early, so every seed moves leadership and the coverage guard no longer fails seeds where it never did.
- `felix-cluster failover` and `felix-cluster consistency` run on the Raft shard
  engine, which `felix-cluster` starts its brokers on (#2985). `failover` waited
  on a gauge only the older engine reports. `consistency` now shows what a
  `Leader` stream loses on Raft: the records its leader acknowledged alone
  before it was lost.
- On a broker that runs its shards on Raft, a cache, counter or consumer-group operation for
  a shard whose Raft member is not open yet (at startup, or before placement reaches the
  broker) is refused as not ready and retried, instead of being written to a hybrid store,
  where nothing would serve it and its directory kept the shard from ever opening on Raft. A
  forwarded one is refused the same way on the owner. No hybrid cache, counter,
  consumer-group or dead-letter store opens a log by itself on such a broker.
- `felixctl backup-point` on a Raft cluster no longer fails with "not led there". The engine check in front of the Raft engine dropped its member list, so `/backup/offsets` listed no Raft member on any broker; it now passes the list through, brokers list every open Raft member, and the collector decides which shards are Raft ones again on every round.
- A learner added to a re-formed stream shard now catches up, so the shard can return to its replication factor. The re-form's gap snapshot carries no records, so the learner first pulls the records below the gap from one voter that offers it, checks each against the base, stages them and adopts them whole, then installs the snapshot. This works for a stream trimmed before its re-form too. Until it holds the base it is not promoted, does not vote, serves no reads and counts toward no commit. A learner that holds its base and still cannot install logs why and counts `felix_broker_raft_held_base_refusals_total`, and pulls again a bounded number of times.
- A copy started in a re-formed epoch, or holding a base it never installed, no longer takes a new copy id at its next open: the stopped member's last batched log mark could land over the start's lowered mark, and an adopted base raised the mark to records Raft never saw, so the open read the log as below its mark.
- A re-form survey reads a copy holding a base it never installed as blank, current or kept, so a plan no longer names it as the source a start then refuses every time.
- During an operator move of a Raft shard to a broker outside its set, requests no longer get `not_ready` while the destination joins. A broker that has no member, or whose member is not a voter yet and knows no leader, forwards to a voter the group's leader reported instead of to the destination placement names (#3011).
- A cluster client's cache watch on a Raft follower now carries on when the shard's leader dies. The follower, left without a leader until the election, ended the watch as lagged, which ends a cluster client's watch; it now ends it as moved for a client that follows moves, at the same resume point, and the watch reopens wherever the shard is served (#3030).
- A cache watch sent to a Raft broker that has no member of the shard open yet, at startup or before placement reaches it after a failover, is now refused as retryable `shard_unavailable`. It was served from the broker's hybrid cache store, which nothing writes on Raft, so the watch joined an empty log: a retained watch was told the key held nothing, and a resume was refused as in the future or with a storage error (#3030).
- A Raft follower that answers a batch of heartbeats no longer refuses a group that answers a
  few milliseconds after the first one. It waits up to a quarter of the heartbeat after the
  first answer, where it used to wait 1 ms past the latest. On a broker stalled by bulk shard
  creation most batches lost a group this way, and a read-index round that needed that group's
  ack found no quorum and started again, so lease and cache reads took 0.5 to 1.8 s (#3032).
- A Raft broker opens each new shard's copy (its directory lock, copy file, rotation and
  log) on the blocking pool instead of a runtime worker. During a bulk create those
  fsyncs ran one shard after another on a worker and stalled the tasks behind them, so
  lease-cache reads on existing shards took over 2 s (#3032).
- A Raft leader with a read waiting on a read-index round sends that group's heartbeats on
  their own instead of in a batch. Under bulk shard creation a follower's member could answer
  its heartbeat 200 to 800 ms late, and in a batch an answer that late is refused as slow, so
  the round found no quorum, waited out the 1.5 s lease and failed. The client then asked
  again through another broker, and lease and cache reads took 2 to 3.3 s (#3032).
- On a Raft shard whose named leader goes down, placement now names the member
  the group elected, read from that leader's floor reports, instead of the
  member leading fewest (#3041). The group's leader does not hand over while a
  voter is down, so before this the assignment could point at a follower until
  the broker came back, and discovery, `felixctl` and dashboards showed the
  wrong broker. The control plane records the elected broker from metadata
  level 52.
- A flush through io_uring (`FELIX_STORAGE_IO_URING=1`) now poisons its log
  if the ring's thread dies before answering it (#3047). Before, the log's
  next flush could fall back to a plain fsync that succeeds after the lost
  one failed, and mark records durable that the kernel had dropped.
- A standalone broker's data directory put back from a backup no longer hands out offsets
  it already handed out after the backup was taken (#3048). Run
  `felix-broker rotate-storage-id` on the restored directory with the broker stopped: each
  Raft group then re-forms from the restored records with its next offsets on the
  backup-point restore's time line, under every fsync mode. `rotate-storage-id` and
  `restore-point` leave a `restore-pending` file while they run, and a broker refuses to
  start while it is there. A copy put back without the tool, such as a rolled-back volume
  snapshot, is still not detected.
- Raft: a consumer group that settled past its own trailing entries no longer describes a
  committed offset above the shard's tail, and a read-index round no majority answers is
  refused after the lease instead of the election timeout, so a group call to a cut-off
  leader fails fast and retryably.
- Raft: `shard_inspect` on a Raft shard's leader reports the log's tail again; the log is
  opened at the shard's incarnation, which the inspector did not look up.
- On a Raft stream, a range read, an offset-for-time lookup and a consumer
  group describe or seek made right after a publish was acknowledged could
  answer as if the publish had not happened. The read barrier now covers
  writes answered on the leader's lease too, and the offset-for-time lookup
  and a group seek pass it; a read that cannot pass it fails as retryable
  instead of answering "nothing yet" (#3050).
- A Raft write openraft refused before appending anything, because the
  leader's lease lapsed or the batch was admitted at another term, is answered
  as an unavailable shard that can be retried, not as an unknown outcome
  (#3050).
- A retained cache watch, or a resume answered with a resnapshot, on a Raft shard now starts from every acknowledged put. A follower serving the watch took its snapshot from what it had applied, so a put its leader had just acknowledged could be missing from the snapshot. The join now passes the group's read barrier first, and is refused as retryable when it cannot (#3050).
- On Raft, a consumer-group write that may have reached the log but was not seen applied (the leader was deposed or stopped after taking it, or the wait ran out) is answered outcome unknown (`quorum_timeout` or `leadership_lost`) instead of a retryable `shard_unavailable`. Only a write refused before it was appended stays retryable.
- A sharded subscription recovers when its entry broker dies. Each lost shard now
  reconnects the client to another known broker and resubscribes through it,
  instead of retrying on the dead connection forever (#3061).
- A sharded subscription that loses a shard's feed before the shard delivered
  anything now resumes at the offset it started from, not at the tail. Records
  written while the shard was being re-established are no longer skipped (#3061).
- A sharded subscription whose resume point was trimmed away now reports the
  skipped records with a `ShardLost` and resumes at the oldest retained offset,
  instead of retrying the refused offset forever.
- An in-memory `Quorum` stream no longer serves without its lease once the fleet
  finalizes `majority_ack` and `lease_free_reads` (#3069). It has no log on its
  followers, so an owner cut off from the control plane could keep acknowledging
  beside the broker the shard was placed on next. Lease-free serving and sessions
  now apply only to shards that keep a log.
- An in-memory stream with a replication factor above 1 no longer keeps an
  empty log on its leader or its followers (#3071, #3158). The broker refuses
  to open the records log of a stream registered in memory, and replication
  reports the shard caught up without one, so moves and drains still finish.
  Its consumer groups' committed positions stay on the leader and do not
  survive a failover.
- The Raft history suite's liveness check no longer reports a serving shard as
  stuck. It counted a drained broker's member that never heard it was removed,
  and compared followers asked before the leader against the leader's commit
  index. `shard_inspect` now reports a Raft member's `voters`, and the check
  measures the majority against the leader's list.
- Raft: a subscriber no longer stalls when the shard's group has removed the member on the broker it asked. A member that placement moved off and that hears no leader now sends the subscribe to the placed leader instead of answering not ready until the client gives up.
- A cache watch on a Raft cache shard that resumes on another member, such as the new leader after a failover, is now replayed from that member's recent changes instead of being resnapshotted. A member serving a watch has the shard's leader append a small watched entry, at most about one every five minutes per watched shard, and every member that applies it records the shard's changes for ten minutes past it. An unwatched shard appends none and records nothing. A resume from before where a member started recording is still resnapshotted (#3087).
- A client subscribing to a shard that answers `not_ready` now asks the other brokers in its book on the following attempts, instead of retrying only the broker it entered through. A redirect or a named leader is still followed at once, and the attempts and backoff are unchanged (#3091).
- Raft: a consumer group created or sought at `latest` now stands at the end of the shard's records, the same tail `describe` reports, instead of past the group's own trailing entries.
- A Raft leader that is deposed, or a member that knows no leader, now ends its subscribers
  with `shard_moved` (no `resume_from`, no owner named) instead of a clean end, so a
  cluster client's subscription follows the shard to wherever it is served next, resuming
  after the last record it saw.
- A Raft shard commits over a peer link slower than its 200 ms heartbeat interval. A leader gave every append and heartbeat up after one heartbeat interval, so with a longer round trip nothing reached a majority and every `Quorum` publish failed. A call now waits up to 800 ms for its answer (`RuntimeConfig::max_peer_deadline`, kept under the shortest election timeout), and the lease still counts from when the message was handed off (#3101).
- On a Raft shard, Kafka `Metadata` names the leader the broker's member of the group follows even when that leader is in a region the broker does not forward to, or the broker has no peer address for it. It used to answer `LEADER_NOT_AVAILABLE` until the route changed. (#3105)
- A Raft broker that a drain swapped out of every replica set, such as one
  stopped with a shutdown hand-off and restarted, now gets shards back
  (#3113). Balance gives it a follower's seat and names it leader when it
  leads two or more fewer than a shard's leader and no member of the set
  does. Before, placement only renamed leaders within a set, so the broker
  stayed empty.
- A `stream_read` on Raft right after an acknowledged publish could come back
  empty: the page stopped at the reading broker's own synced offset, which can
  trail a commit a majority already synced. It now reads to the commit (#3115).
- A Raft leader now asks its followers for written reports as soon as a
  `Quorum` write waits on them (#3117). Before, a write that committed
  before its wait first ran left the leader not asking, so the next
  `Quorum` write on a stream that does not fsync on commit was acknowledged
  only once the leader had applied it, not at the written majority.
- Balance now moves an RF 1 Raft shard onto a live broker that leads two or
  more fewer than the shard's leader (#3118). Before, a broker with no RF 1
  shard, such as a new one or one a shard was moved off, never got one
  unless an operator moved it. The move is the one an operator move makes:
  the set grows to both brokers, then shrinks to the new one once its copy
  votes.
- On a broker that runs its shards on Raft, a cache or counter operation for a shard whose
  Raft member is not open yet (at startup, or before placement reaches the broker) is refused
  as not ready and retried, instead of being written to the hybrid's cache or counter store,
  where nothing would serve it and its directory kept the shard from ever opening on Raft.
  The hybrid's cache and counter stores open no log by themselves on such a broker.
- The Raft simulator no longer hands work to real threads (#3126). The
  log's index reservation, the `vouched-unsynced` marker, the root gate
  and the kept-copy scan of a group open went to tokio's blocking pool
  under the simulator, so a run depended on the machine's speed and a
  coverage build could fail a seed the plain build passed. A run that
  starts a blocking-pool thread now fails with a finding, and the finding
  for an opened term missing from the final log says where that log was
  read and which members still hold the term.
- On Raft, a `latest` subscription could report a `live_offset` past its
  `start_offset` while the leader held entries it had not committed, and those
  records then arrived live. `live_offset` now stops at the committed tail
  (#3129).
- The `felix-cluster client-fixture` cluster now reports ready only once every
  Raft shard is led by the broker placement names (#3130). Before, a client
  suite could publish while a new group was still handing its first
  leadership over, and a plain keyed publish to that shard was refused as not
  ready.
- The cluster test harness's `Cluster::start` now waits until every Raft shard
  is led by the broker placement names (#3157). Before, a test could read a
  shard's owner while the broker that formed the group still led it, and
  watch the leader move or its first publish be refused. A test of the
  hand-over itself sets `ClusterConfig::pending_raft_hand_overs`.
- `felixctl backup-point` takes a Raft shard's point only when a majority of each of the shard's voter sets answered in the same round (both sets during a membership change). Before, a deposed leader that answered alone could be read as current, and a restore from that point dropped every write the newer leader acknowledged. A shard short of a majority is asked again, and then the command fails naming it. `/backup/offsets` now lists each Raft member's id, voter sets and the entry its membership is from.
- A publish to a Raft shard that the leader refuses before writing any of it
  (its lease lapsed, or it no longer leads the term) is now answered at once
  with that refusal, `shard_unavailable` / `not_ready`, which a client may send
  again (#3199). Before, it waited behind an earlier batch that had been
  acknowledged and not yet committed, and if that batch never settled the
  publisher got `quorum_timeout` 10 s later, an outcome-unknown answer for a
  batch that was never written. The `quorum_timeout` message no longer says the
  batch is durable on the leader: it reads "the batch did not reach a majority
  within ...", since a Raft leader can time out before its log has the batch.
- On Raft, an operator's move of a shard's leader to another member of its set completes while
  one member is down. It used to be accepted and then undone on the next placement pass. The
  group's leader now hands over to an operator's choice while a majority is caught up; the move
  is refused with `member_down` when fewer than a majority are serving, and given up after two
  minutes (`raft_leader_timed_out`) if it does not land (#3234).
- A broker now locks its data directory for as long as it runs, before it
  reads or writes anything there. A second broker pointed at the same
  directory stops at startup, before it is ready, with an error naming the
  directory, instead of writing its run record and possibly rotating the
  storage id under the first. `felix-broker restore-point` and
  `felix-broker rotate-storage-id` take the same lock, so they refuse to run
  while a broker holds the directory. The broker lets the lock go only once
  it has stopped every task that writes there and shut storage down, after
  the drain or after a start that failed once storage was open, such as one
  whose listener port was taken. The kernel lets it go when the process
  dies, so a crash leaves nothing to clean up and a broker restarted in the
  same process starts (#3250).
- A Raft leader no longer stops heartbeating while it purges its log behind
  a slow fsync. openraft runs the purge on the member's core, often right
  after a follower goes away, and the purge waited for the log's flush lock;
  on a slow disk the leader lost its lease and publishes timed out. The
  purge now writes its purged id and returns, and the segments below it are
  unlinked behind it. Segments a crash leaves below the purged id are not
  entries, are ignored at open and are removed by the next purge. An unlink
  that fails stops the log, as the failed purge did before. A call
  into the log that outlasts a heartbeat is counted in
  `felix_storage_raft_log_slow_calls_total` and logged (#3263).
- A conditional head trim on a Raft shard no longer writes a trim below a
  floor the leader already answered. A majority can commit a trim before the
  leader's own log has synced it, and its floor applies on the leader only
  after that sync; a lower trim checked in between was written instead of
  answered as a no-op. The check now waits for pending trims to apply.
- Raft: a copy that a re-form never read, as on a broker wrongly declared dead or one that comes back from an old backup, no longer elects itself in its old membership. A broker refuses to open, and closes, a member whose copy names an older group epoch than the control plane's record, unless a re-form stopped it or is starting it; a copy ahead of the record is left open. Raft group messages now carry the sending copy's re-form epoch (Raft wire layout 7), and a member refuses a message from any other epoch. Brokers on layout 6 and on layout 7 refuse each other's Raft messages, so upgrade every broker together. The window before a cut-off copy sees the new record stays open; a control-plane lease for it is tracked in #3343. (#3289)
- Raft: a re-form from a backup point is blocked until its time line plus gap is far enough
  above the shard's floor and every earlier epoch's first index to clear what that epoch can
  have given out: a full 2^32 with the default gap, about four and a half minutes. Before,
  a restore planned soon after an epoch whose control-plane clock ran ahead, or one planned
  with a smaller gap than an earlier epoch's, could start below offsets that epoch had
  acknowledged and give them out again. An `offset_gap` above 2^40 is now refused, since
  the bound assumes no epoch starts further above the line. The control-plane clocks must
  agree within about four minutes. (#3291)
- Raft: an RF 1 shard re-forming itself after a restore, on a standalone broker or in a
  cluster, now waits until its time line clears the copy's last index, the offset floor and
  every earlier epoch's first index by 2^32, about four and a half minutes of clock. Before,
  it took the line from the broker's clock with no check, so a clock stepped back, or a
  directory restored onto a host whose clock was behind, could start the epoch below offsets
  an earlier epoch had acknowledged. The shard starts by itself once the wait is over, and
  the log says how long that is. Re-forms after a relaxed crash do not wait. `felixctl raft
  reform plan` now refuses an `--offset-gap` above 2^40 before sending, and a restore plan
  blocked for being too soon says how long to wait and what a short gap adds. (#3297)
- On the Raft shard engine, draining a broker now moves a shard it leads with replication
  factor 1 to a live broker, so the shutdown hand-off finishes (#3301). The set grows to
  both brokers and shrinks to the new one once its copy votes, so the draining broker stays
  leader and voter until then. A shard whose members all drain swaps a follower for a live
  broker first instead of waiting.
- On the Raft shard engine, draining a broker that is the only member of a shard whose
  replication factor is above 1 now finishes (#3303). The set grows by one live broker
  while the draining broker keeps leading, the lead moves once the new copy votes, and the
  old copy is then swapped out.
- The Raft re-form model checks a standalone group's self re-form together with the operator's abandon (#3306).
- A relaxed crash keeps the Raft marks it can vouch for, so a re-form counts the votes of
  followers that lost power (#3309). Before a relaxed crash rotates the storage id, the start
  checks the root's marks against the run witness and the control plane's copy of its root
  sequence. When they hold, the marks are kept aside, and each copy that still meets them
  is kept as a power cut instead of a restore. A directory older than its registration is
  recorded as a restore.
- A cluster Raft shard with one replica that a relaxed crash rotated no longer stays held when its member opened before registration enabled `raft_alone_reform`, or before its assignment named the broker alone: the feed pass reopens the never-formed member once it can re-form, and the broker logs why it waited (#3312).
- A Raft voter that died after its shard's set changed, before it reported its copy again,
  no longer blocks every later placement step for the shard. Placement records the dead
  voter's copy from the voters the group reported, so the target for the set is stored and
  the voter is then replaced (#3313).
- A Raft member opened right after a restart no longer fsyncs every commit on a broker
  configured for `periodic` or `none` until it next opens. The open pass now waits, for
  up to 10 s, until the broker's registration has said which fleet features are enabled,
  so the member reads `raft_written_commit` and `raft_alone_reform` as the fleet has them
  (#3316).
- A Kafka fetch long-polling on a broker that stops leading its partition is answered
  `NOT_LEADER_OR_FOLLOWER` when it next wakes, instead of returning records once more
  from the broker's follower copy on Raft and hearing "not leader" one wait later (#3318).
- A planned leadership hand-over of a Raft shard (graceful shutdown, leader balance, an
  operator move) now answers a publish already in flight by its commit when it commits
  before the hand-over, instead of with `leadership_lost`. The old leader waits, within
  the same bound as before, until it has applied its whole log before it hands over. A
  publish can still, rarely, get `leadership_lost` (outcome unknown) when it is appended
  just after that check or the bound runs out; it is never acked unless it committed
  (#3324).
- A Raft stream or cache shard created while fewer brokers were live than its replication
  factor now forms once enough brokers join. Placement writes its full set in one step,
  since no group can have formed on a short set; before, the brokers waited for a full set
  and the control plane waited for their reports, so the shard stayed unformed for good
  (#3331). While it waits, placement logs the shard and the reason at info about once a
  minute.
  A leader that died or started draining before the group formed is left out of that write,
  and a live broker leads instead.
- A cache watch on a Raft shard that resumes from an older offset, a watch from offset 0
  on a shard nobody watched included, is replayed from the member's Raft log, as the
  hybrid replays its shard log, instead of being handed a resnapshot. Only a resume from
  an offset the member's snapshot already covers is resnapshotted (#3335).
- Moving a one-replica Raft shard back to its old broker right after the move started
  answers 409 `set_unsettled`, and succeeds on retry once the grown set's copy ids and
  voters are reported, instead of a 500 (#3336). A write the store refuses from the move
  API is now 409 `conflict`, never a 500.
- A one-replica Raft move finishes as soon as the leader reports the destination voting,
  instead of at the next placement pass a minute later (#3337). A leader's report of new
  voters, and a changed Raft copy id, now wake placement; repeats of the same voters do
  not.
- A cache write (put, conditional put, delete, counter add) that reached a Raft
  cache shard's leader through another broker, and whose outcome was unknown
  because the leader lost leadership or timed out before the commit, was answered
  as retryable `shard_unavailable`. A client that re-sent it could apply it twice:
  a counter add counted twice, a put restarted its TTL, and a conditional write
  was answered as refused for a write that had landed. It is now answered
  `unacknowledged` when the leader lost leadership and `storage` when the commit
  wait ran out, both `outcome_unknown`. A forwarded write whose answer is lost or
  unreadable, a plain delete included, or that was in flight when the forwarding
  broker shut down, is reported `unacknowledged` instead of being sent again. A
  cache write a leader refused because its lease had lapsed is answered
  retryable `shard_unavailable`, directly or forwarded, since nothing was
  written. A forwarded cache write too large for the shard's log is answered
  `invalid_request`, as the same write sent directly is (#3338).
- A broker learns a Raft shard's new membership target as soon as the control plane
  writes it after a move, drain, top-up or replace, instead of up to one sync interval
  later. A change on the assignment feed that moved nothing on the broker, such as
  another broker's copy id, left the watch idle for the rest of the interval (#3339).
- A Raft re-form no longer cuts every copy to its saved commit because one voter stood for election alone and lost (#3351). A vote's term now counts toward the re-form's top term only when a majority of some voter set voted at or above it; a term no majority reached elected nobody and holds no entry. An unknown vote still counts as reaching it.
- On a Raft shard, an ack that a consumer group answered OK is never handed out
  again, even after a change of leader. An ack above a gap (a record acknowledged
  while an earlier one is still out) used to live only in the leader's memory, so
  the next leader restored its claim and redelivered the record once it lapsed.
  It is now a group entry of its own (op 8), kept in the group table and its
  snapshot (table version 3), and the ack is answered once that entry has applied
  (#3360).
- A Raft stream shard snapshot whose consumer-group table is older than
  version 3, as a v0.8.0-preview.1 data directory holds, is refused rather
  than loaded without its acks. Recreate the shard (#3360).
- On a Raft follower that skipped ahead while nobody was subscribed, the first event after a
  leader change now counts every offset below it that holds no event in `skipped_before`
  (#3412). A pass that found only the new term's blank used up the count, so the next event
  counted from the blank alone and a reader saw a gap nobody announced.
- `FELIX_START_WITHOUT_CONTROLPLANE` works on a release build again. A broker started from its
  control-plane view only if the view's fleet had finalized `replica_election`, which no release
  broker reports since the hybrid engine was retired, so every such start waited for the control
  plane. The check is gone: a start from the view opens no Raft member until the control plane
  has answered its restore check, and each Raft group elects its own leader (#3420).
- A broker started from its control-plane view opens its Raft members only once it has applied
  a routes answer from the control plane, never on the routes the view seeded, so a stream
  deleted while it was down is not reopened (#3420).
- Deleting a durable stream or a cache, or the namespace or tenant holding one, answers only
  once a majority of every voter set of its Raft groups has stopped its member. Until then
  the old group could acknowledge a write, including one to a stream or cache created again
  under the same name, and then lose it (#3433). A delete that does not finish within 20
  seconds answers `503` `deleting`, creating the name answers `503` `deleting` meanwhile, and
  retrying the delete waits on the same fence. Brokers report stopped members on their
  heartbeats. A broker declared dead counts as stopped. The fence needs metadata level 57.
- Raft cache groups run on a group thread of their own, so a lease-cache read no longer waits
  seconds behind hundreds of stream shards being created at once (#3470).
- Raft: a subscriber whose replay was refused right after `subscribed`, by a leader still settling at a leader transfer, no longer stops for good. The broker reset the event stream, which could discard the stream's hello before the client read it, and the client then waited for that stream forever. The broker now ends such a replay with `shard_moved` naming no owner, which the client follows from its last offset, and the Rust client stops waiting for an event stream after its connect timeout and retries the subscribe (#3502).
- Work every Raft group on a broker shares no longer waits for one group's thread: heartbeat
  batches and the data root's mark writes run on the broker runtime, and a peer's connection
  list is no longer an async lock. A lease-cache read or renewal no longer waits behind a group
  thread busy with stream shards being created in bulk (#3503).
- On a Raft cache shard, two concurrent writes through the same broker could hand the later one a floor past the earlier one, so the earlier write was answered "the shard holds no answer for a write it was sent once" without being applied. A write now takes its sequence and its place among the waiting writes under one lock.
- A Raft shard whose new member's broker died before it opened a copy is no longer stuck short of a copy. No target is stored until every member reports a copy, so the swap or top-up that seated that broker never reached the group and placement waited on it for good. Once the broker is lost, its seat now goes to another live broker, provided the group has formed and its reported voters do not name the broker. The write still has to keep a majority of the reported voters (#3310).
- `felixctl inspect shard` on a Raft shard lists the leader's account of each
  follower again (`shipping` or `stalled`), read from its group's replication
  progress.
- A Raft re-form now starts on the brokers. The epoch write lands at the generation the shard already had, and the broker dropped it as a stale change, so its stopped copies waited for good and the apply never left `starting`.
- On a Raft shard, a subscribe to a broker with no member of the shard's group is redirected with `NotLeader` to the leader placement chose, as on the hybrid, instead of refused as still opening. A publish or subscribe that would forward to a Raft leader in a region with no bridge is refused with `region_not_routable` instead of forwarded.
- On Raft, placement now adds members to a shard's set that is short of its replication factor, one live broker outside the set per write, until the set is back at the factor. Before, nothing grew such a set, so a shard an abandon left on one copy, or one placed while too few brokers were live, kept acknowledging `Quorum` writes on fewer copies than its factor for good. The step is `raft_top_up`.
- On Raft, `felix_shards_under_replicated` and `GET /v1/placement/replication` count only the copies a shard's group reports voting, so a learner that never catches up no longer hides a shard short of its factor.

### Performance
- A new Raft cluster of thousands of shards reaches its first leaders and its
  placed leaders sooner (#2317). Brokers send their copy id reports as fast as
  the control plane answers them, instead of 32 per broker per second, and a
  broker runs up to 8 placement hand-overs at once and starts up to 20 a
  second, up from 2 and 5.
- A Raft vote at a new term is saved with half the fsyncs: the ballot file
  alone carries the raised term, and the replica state follows with the next
  commit write. When 2,000 groups lose their leader together on a disk held to
  5 ms an fsync, the model of the election bound has them all led in 23 s
  instead of 43 s (#2317).
- A Raft shard's publish task is woken once per call to openraft instead of
  again for every batch's answer (#2577). Each record now carries a
  responder that tells its batch directly where openraft applies or refuses
  it, so a drain of many batches costs one task wake and one channel send
  per batch, not one per record plus a hop through the publish task.
- A Raft shard under periodic fsync acknowledges a `Quorum` publish at a
  written majority again, without waiting for the leader to apply it
  (#2924). Followers on written-commit logs now send their written report
  after answering an append, as followers that fsync first already did. At
  RF 3 with one record per publish this cuts p99 from about 190 ms to about
  27 ms, level with the hybrid on the same machine.
- A log's append thread no longer polls for 20 µs after every append on a
  quiet log: it polls only while appends keep arriving within that window,
  and a flush with no append queued no longer wakes the thread at all. This
  cuts the CPU a lone publisher's append costs on both engines (#2936).
- A Raft publish answered at its commit is woken once, by openraft's answer at the apply, instead of first by its write and then by the commit.
- A Raft leader no longer sends each follower an extra append carrying only
  a new commit index after every write (#2936). That append now waits up to
  1 ms for the next one, which carries the commit instead, so one-at-a-time
  writes at RF 3 send two fewer peer messages each. With no write after it,
  a commit still leaves for the followers within 1 to 2 ms.
- A Raft shard's publish, read and engine lookup no longer copy the member's
  whole Raft metrics on every call to check that the member exists (#2936).
- Raft groups run on group threads, one per four cores and at most 8 (none
  under four cores). Each group's openraft tasks and publish task share one
  single-threaded runtime, so the wake-ups inside a write are queue pushes
  instead of cross-thread wake-ups, and one wake-up of a thread serves every
  ready group on it. Raft CPU per message falls 12-33% (#2936).
- A Raft publish wakes fewer tasks between its commit and its answer: a batch with nothing held ahead of it is fanned out on its publisher's task instead of a release task spawned for it, and a publish answered at its commit no longer also waits for its flush.
- A Raft write that completes right after another is no longer answered up to a millisecond late: openraft's 1 us batching sleep yields instead of waiting for tokio's next timer tick (#2936).
- A `Quorum` publish on a Raft shard whose followers do not fsync on commit
  no longer costs each follower a task and a written-report message per
  append (#2936). The follower's answer to the append already comes at the
  write, so the leader counts that answer as the report.
- A Raft log keeps the committed entries its state machine has not applied yet in memory, up to 64 MiB per log, so apply no longer reads them back from the segments when commit runs more than 4 MiB ahead. A busy single-member group read every record back on its group thread before it could acknowledge the write (#3428).
- The `felix-broker` binary uses mimalloc as its global allocator, behind the default-on `mimalloc` feature of `felix-broker-service`. Build with `--no-default-features --features raft` to get the system allocator.
- Opening a log no longer allocates and zeroes a fresh 64 KiB read window per segment read.
  Each thread keeps one window, and a read ahead stops at the bytes the segment holds, so a
  broker opening many small Raft shards touches far less fresh memory.
- Append threads poll for their next append only while a process-wide spin
  slot is free (none under four cores, one under eight, one per core from
  eight up), and a caller no longer polls for its append's
  result on a runtime worker. On a small machine
  busy logs no longer leave more spinning threads than cores (#3448).
- Raft group threads start at eight cores instead of four, and a new group
  goes to the least busy group thread rather than only the one with the
  fewest groups. Groups opened in a burst, as in a failover, spread across
  the threads (#3448).
- A small append to a Raft log with nothing queued on the log's append thread now writes on the calling task instead of handing over to the thread and waiting for its reply, which saved about 26 µs per publish at one in flight in a hop trace (#3483). Append order and the commit sequencer's turn are unchanged: the inline write holds the thread's turn and is refused while any job is queued or running. Batches over 128 KiB still go to the thread, as do all appends for a second after a write slower than 10 ms.
- The broker turns transparent huge pages off for its allocator at start-up. With 1,500 idle
  RF 3 shards on each of three brokers, resident memory was 889 MB per broker with them on
  and 602 MB with them off, for about 3% more idle CPU. Set `MIMALLOC_ALLOW_THP=1` to keep
  them on.
- Fewer copies and lookups on the publish and replication paths. A shared
  subscriber frame and a Raft append's body go to QUIC without being copied, a
  Raft append is encoded into one buffer sized for its entries, and a publish is
  dispatched once, with its shard key, its leader and its publish grant answered
  without allocating. A tenant past `FELIX_TENANT_METRICS_MAX` no longer takes a
  global write lock on every publish, and the unacknowledged binary publish span
  is trace level, like the other publish paths.
- The PR perf gate and the environment A/B build `latency-demo` with the features a
  release ships plus `demo`, instead of `--all-features`, which also measured
  perf_debug, telemetry and fault-injection hooks.
  Published perf history steps at this change: earlier points were built with
  `--all-features`, so compare across it with care.
- Raft heartbeats for members on one broker that go out within 1 ms are sent as one message (`RuntimeConfig::beat_window`), behind the new `RAFT_BEATS` peer capability. 24 idle groups cost a broker 6 Raft messages a second instead of 72 in the unit harness. A peer without the capability gets each heartbeat on its own (#2939).
- A Raft broker syncs its vouched-unsynced marker once at startup instead of
  once per publish until the first sync lands. Each publish that acked at
  written started its own sync of the marker and its directory, and on APFS
  those full flushes stalled the log's writes: about 1.2 ms on the first 2%
  of publishes. Callers now wait for the sync already in flight.

### Documentation
- The backup and restore guide says restoring a whole Raft cluster from a backup point is not supported yet (every shard answers "not ready"), and describes the rebuild of one broker's copy that works today (#2983).
- The quickstart, the local deployment page and the Leader vs Quorum demo page
  describe the Raft shard engine that `felix-cluster up` runs, and say which
  compose images run it (#2985).
- The `FelixRaftReform` model now checks a standalone broker's self re-form
  through a second relaxed crash, between any two of its steps or after it
  finished (#3048).
- The README now opens with a copy-paste path that starts a broker, publishes three records and reads them back, and the quickstart page uses the same commands.

## [0.8.0-preview.1] - 2026-11-19

### Security
- Each release now signs the server `SHA256SUMS` with Sigstore and publishes
  `SHA256SUMS.sigstore.json` next to it, so the archive can be verified with
  `cosign verify-blob` (#2796).
- With `FELIX_TLS_CLIENT_CERT_BIND_SUBJECT=true`, the owner of a shard now
  checks the client-certificate binding on publishes and cache operations
  another broker forwards to it (#2812). Before, only the broker the client
  connected to checked it, so a forwarding broker that did not bind, or a peer
  that skipped the check, could use a token without its certificate. The
  forward now carries the client's certificate chain in a new `ClientCertified`
  envelope (internal kind 66, capability `CLIENT_CERTS`), and the owner
  verifies it against its own `FELIX_TLS_CLIENT_CA`. A binding owner refuses a
  forward without one, including every forward from a broker on an older
  release, so upgrade all brokers of a binding cluster before relying on
  forwarding. A client that logs in without a certificate, such as MQTT over
  plain TCP, is then served only on shards its own broker owns. Only a broker
  that binds offers `CLIENT_CERTS`, so a cluster that does not bind exchanges
  the same frames as before.

### Added
`subscribe` takes an optional `end` offset: the subscription delivers a durable stream shard's records from its start up to `end` and finishes with `subscription_ended`, on the binary event path. A range below the committed tail is read from disk and never joins fanout; one above it follows live delivery and cuts at `end`. Negotiated with the extended feature bit `FEATURE_SUBSCRIBE_END` (`0x80` in the second word), so an older broker is never sent the field. Rust: `Connection::subscribe_range`, `Client::subscribe_range`, `Subscription::reached_end` (#1053).
- MQTT subscribe on one broker (#1692). A device can subscribe to topics under a mounted stream, with `+` and `#`, at QoS 0 and 1 in a clean session, and is sent matching messages with `PUBACK` handling and a `Receive Maximum` bound. A slow device delays only itself. Reads are bounded by what the shard has committed, on the default engine and on Raft shards. Persistent sessions, retained messages, QoS 2 and reading shards owned by other brokers are not built. A message larger than a 5.0 client's `Maximum Packet Size` is discarded as if delivered, and `FELIX_MQTT_MAX_READERS` (default 4096, gauge `felix_mqtt_readers`) caps subscription readers per broker; a SUBSCRIBE past it is refused with 0x97.
- The Raft log adapter over `DiskLog` now purges and keeps snapshots (#2167): `purge` with a
  persisted purged id (also past the log's end, as openraft asks at startup), and
  `SnapshotStore`, one file that holds a snapshot's id, membership and data. The adapter passes
  openraft's whole storage suite. Nothing runs on it yet.
- `felix-storage` gains a `raft` cargo feature with the read side of the Raft
  log adapter (#2167): a `DiskLog` read as an openraft 0.10.0 log, one record
  per entry, with the term taken from the generation in the record header.
  Nothing uses it yet. openraft is pinned to `=0.10.0` for it.
- The Raft log adapter over `DiskLog` now writes (#2167): `append` with openraft's
  `IOFlushed` callback, `truncate_after`, `save_vote` and the committed id. A log opened with
  `LogConfig::raft_log` is segment format v9 from its first segment, takes
  membership records and refuses retention bounds. Nothing runs on it yet.
- New fleet feature `record_generations` (#2167), groundwork for per-shard
  Raft: it moves durable stream logs onto segment format v9, with every record
  stamped with the generation of the leader that wrote it, and lets a shard
  save a committed vote. Brokers report it and an operator finalizes it once
  `generation_start` is; a new cluster does not finalize it. It is one-way: an
  older broker cannot open a v9 segment. A single broker stays on the older
  format.
- Storage reads segment format v9, whose record headers carry the writing
  leader's generation (#2167). Startup recovery treats a v9 header cut short,
  generation included, as a torn tail and refuses a log whose generations
  fall, inside a segment or from one segment to the next.
- Replication carries the generation that wrote each record (#2167). A new
  peer capability, `writer_generations`, adds the writers to a replication
  batch and a tail fetch; a follower on segment format v9 stamps each record
  with them instead of its own accepted generation, and refuses a batch that
  does not name them. A record below the log's generation floor is refused
  as a divergence rather than raised to it, and a leader whose accepted
  generation moved past its own is refused instead of stamping the newer one.
  `record_generations` is still not reported by brokers, so nothing changes
  on disk yet. Without the capability, peers exchange the same frames as
  before.
- The metadata store's member file, for the control plane's move to the
  segment store (#2228). `store/member` holds the cluster id, the
  vote-withheld flag and the converted and started marks, under one checksum,
  and is replaced by one rename that is on disk before a change returns. A
  store is created whole, member file and `log/` together, and a store missing
  either is refused. A start is decided from the names in the data directory
  and that file, without reading `raft.redb`. A snapshot's leftover temporary
  is now deleted at open, and a snapshot with its reserved bytes set is
  refused.
  The format is in `docs/storage-format.md`.
- The metadata store opens as one piece, for the control plane's move to the
  segment store (#2230, #2341). `MetadataStore::open` decides the start
  before it writes anything, takes an exclusive lock on `store/lock` (a second
  process, or the same store through a symlink, is refused), and opens the
  log as a Raft log fsynced on commit. It refuses a log purged past its
  snapshot and a saved committed id whose entry is of another term, empties a
  log that a snapshot fully covers, and withholds the member's vote when the
  log is blank beside a snapshot. A purge past the stored snapshot is hidden
  in memory instead of removed, so a restart never finds a log that starts
  after its snapshot, and an append that would leave such a log is an error.
  The control plane does not use the store yet, so nothing changes for a
  running cluster. The rules are in `docs/storage-format.md`.
- `felix_meta_raft_term` and the status route's term show a term of 2^62 or more with 2^62
  taken off, the range a store converted from redb would use (#2230). No store reaches it
  today.
- `task lint` checks that `felix-broker` and the broker binary do not depend on openraft and
  that openraft's types stay in `felix-storage`'s `raft_log` and the control plane's
  `src/raft/` (`scripts/check-openraft-containment.sh`).
- `RaftHandle::enter_group` is now `async`.
- A runtime for per-shard Raft groups (#2231), behind the `raft` cargo feature of
  `felix-replication`, which no release enables: many openraft groups on one broker, each on a
  shard's log, with one ticker for all of them in place of a timer per group. No shard runs on
  it yet.
- The runtime slows an idle group's heartbeat to once every 2 s after 5 s without an entry, and
  reports each log's written and flushed positions for the publish path to wait on (#2231).
- The runtime keeps every record under a snapshot and no member installs one from a peer, a
  close holds its shard until the member has stopped, a leader heartbeats fast again when a
  follower misses a heartbeat, and a ticker that panics is restarted and counted in
  `felix_broker_raft_ticker_restarts_total` (#2231).
- The Raft engine says what is committed (#2233). A shard's state machine publishes the commit
  index as it applies entries. `raft::RaftEngine::await_commit` waits on it and checks the term
  of the entry at the write's offset, `read_bound` is the commit index plus one, and
  `confirm_read` is a read-index round. A leader reports `opened` once the blank entry of its
  term is committed and `deposed` when it stops leading that term. Behind the `raft` feature; no
  shard is routed to it.
- Raft shards deliver committed records only (#2233). `raft::RaftEngine::publish` proposes a
  batch through the stream's new hand-over order (`Broker::propose_publish`), and the batch is
  fanned out from the publisher's own bytes, in offset order, once it is committed under the
  term that wrote it. A batch that times out keeps its place and is still delivered if it commits,
  and offsets taken by blank and membership entries reach subscribers as skipped, not dropped.
  `raft::RaftReads` bounds every reader at the commit index, at every
  consistency level, and `RaftEngine::follow_commits` wakes them as it moves. Behind the `raft`
  feature; no shard is routed to it.
- A Raft shard's directory holds an `engine` marker file, written durably
  before the shard's log is first opened
  (`felix_storage::disk_log::engine_marker::claim_for_raft`, #2233). The
  hybrid engine refuses to open a directory that holds it, and a Raft member
  refuses a directory that holds segments without it, so two brokers that
  disagree on a shard's engine cannot both write one log.
- felix-sim runs groups of the per-shard Raft engine on virtual time (#2233): `felix_sim::raft`,
  with link faults, skewed timers, live subscribers, the history checker and group checks, and a
  bound that fails a stalled run. Test-only, behind the crate's `raft` feature. See "Raft groups"
  in `docs/simulation.md`.
- The Raft log adapter tells a proposer where its entry was written (#2233). A command may
  carry a `WrittenToken`, in memory only, and `append` resolves it with the entry's index and
  term once the entry is written and before the fsync. Nothing sets one yet.
- The Raft engine takes publishes (#2233). `raft::RaftEngine::propose` queues a batch in the
  shard's commit order, and one task per shard hands everything queued to openraft in one
  `client_write_many`. The publisher is answered once its records are written, or fsynced on a
  stream that fsyncs on commit. A publish puts an idle group back on fast heartbeats. Behind the
  `raft` feature; no shard is routed to it.
- `felix-broker` can open a durable stream shard over a log that belongs to
  its shard's engine, a Raft group member (#2233):
  `Broker::open_stream_on_engine_log`. The stream starts at what the engine
  committed, refuses every write that takes its own offsets with
  `BrokerError::NotOnEngineStream` (#2446), and keeps its commit hold when
  the leader is deposed. `Broker::leave_durable_streams_to_engines` stops a
  broker opening a log of its own for a durable stream; a shard its engine
  has not opened answers `BrokerError::ShardNotOpen`. `propose_publish`
  refuses with `BrokerError::ProposalsStalled` while the oldest batch still
  waiting for its commit has waited past the publish timeout, and a reader
  resuming after a batch that was given up on starts above it (#2428).
  Nothing in the broker service opens a stream this way yet.
- A `Quorum` write on a stream that does not fsync on commit can be acknowledged once a majority
  has written it (#2233). A follower tells the leader its written position before its fsync, over
  the peer transport, when the leader's append asks. `raft::RaftEngine::await_quorum_ack` returns
  at the commit or once a majority of the voters has written the record, whichever is first. The
  count takes voters only, both halves of a joint membership, and only reports at the leader's
  own term. The commit index and the read bound still use fsynced positions; votes compare
  written logs, as openraft does, so a voter holding an acknowledged record refuses a candidate
  without it.
  `docs/formal/FelixRaftWritten.tla` models it. Behind the `raft` feature; no shard is routed to
  it.
- `FELIX_SHARD_ENGINE` (`hybrid` by default) names the engine that replicates
  a broker's durable stream shards (#2233). With `raft`, each durable stream
  shard is one Raft group: publishes commit through the group, subscribers are
  served on its leader (a follower answers with a redirect to it), and a
  stopped leader is replaced by election. It is for fresh clusters only, and
  every broker must say the same: a broker that shares a durable stream shard
  with a broker on the other engine closes the shard, refuses requests for it
  with "the shard's brokers run different shard engines" and counts it in
  `felix_broker_shard_engine_refused_total`. It needs a build with the `raft` cargo
  feature, a cluster identity, the broker-internal listener and durable
  storage; a broker missing one refuses to start and says which. A stream on
  Raft takes plain publishes only: idempotent and conditional publishes,
  atomic commits, head trims, record headers, consumer groups, Kafka produce
  and MQTT publish are refused by name (#2446). A shard's group forms once
  placement names as many brokers as the stream's replication factor and keeps
  those members: moves, drains and broker replacement are not supported on
  Raft shards yet (#2235), and `felix_broker_raft_shards_off_placement` counts
  shards whose placement no longer matches their group. An unknown value is
  refused instead of read as the default.
- Per-shard Raft (behind the `raft` cargo feature, which no release enables): a broker now tells
  the Raft member it leads the target the shard feed carries, once per feed pass, and only from a
  feed answer that started after the term began and reaches the feed head a heartbeat sent after
  it brought. A new leader is told again for its own term, so it never acts on a target an
  earlier leader held (#2235, #2591). A target from a placement incarnation below the one the
  heartbeat reports, from a control-plane member that has not applied a restore, is neither told
  nor acted on, and a fresh view with no target tells the leader so, which lets placement move it. The `felix_broker_raft_shards_off_placement` warning now
  says the group is converging to its target.
- Per-shard Raft (behind the `raft` cargo feature, which no release enables): a group's leader
  now makes its membership match a target it is told (`GroupRuntime::retarget`): it adds new
  members as learners, changes the voters once they have caught up, and hands leadership over
  first when the target leaves it out (#2235). It never writes a membership without itself and
  never keeps a voter that left as a learner (#2498). `GroupRuntime::target_members` names a
  target's members by the copy each broker holds. The control plane does not send targets
  yet. Progress is in `GroupStatus::membership` and four `felix_broker_raft_membership_*`
  metrics.
The `FelixRaftPlacement` TLA+ model now covers membership changes driven by the control plane's target: target versions that carry a restore incarnation, leaders that act on no target older than their log's membership, deletes of removed copies decided on every member's membership report, leadership transfer when the target leaves the leader out, and openraft 0.10's single-entry change (#2235, #2385).
A shard that switched to Raft now carries the Raft copy id each broker in its set reported (`raft_copy_ids`) and the target they make (`raft_target`: a counter and the members), at metadata level 36. Brokers report ids through `POST /v1/nodes/{node_id}/raft-copy-id`, with their registration incarnation and time; a report from an earlier process of the node is refused, including one from before the node was deleted and registered again. The counter rises only when the members change, survives a control-plane leader change, and a restore brings back the backup's counter under a raised placement incarnation. A target change is refused, and the assignment feeds leave the target out, while any registered broker has not acknowledged the placement incarnation; the feeds send it as `target` with `version: {incarnation, counter}`. Brokers do not send ids or use targets yet (#2235).
- A cache shard's cache and counters can run as one Raft group (#2238). The leader stamps each
  write with the log's time and every member applies it the same way, a retried write gets its
  first answer, a read waits for the read index to be applied, and an expired key is deleted by
  a committed entry before it reads absent. Snapshots carry the state, so a member that installs
  one answers like one that replayed the log. Behind the `raft` feature; no shard is routed to it.
- The control plane's side of a shard's switch to Raft: a seal order
  (`POST /v1/placement/seal/...`), the seal leader's report and give-up
  (`POST /v1/nodes/{node_id}/seal-report`, `seal-give-up`), recorded on the
  shard's assignment as `switch`. One report wins a seal's generation, a
  give-up never lands beside it, and a switched shard takes no hybrid
  write: placement skips it and an operator move, cancel or abandon on it
  is refused as 409 `switched`. Metadata level 34; a seal is ordered only
  once the fleet has finalized `shard_raft`, which no build reports yet
  (#2242).
- The seal that moves a shard to Raft goes over the wire (#2242): `SealFence`,
  `SealAck` and the `FromCopy` envelope, behind the new `SWITCH_SEAL` peer
  capability, which only a build with the Raft engine offers. A copy that
  promised a seal takes batches only from the sealing copy, refuses rebuilds,
  bootstraps and election ballots, and keeps its log from retention. A
  leader's batch that crossed its own promise is retried instead of fencing
  the follower, a seal acknowledgement on a large log is checked off the
  request and digested once, a copy that accepted a later generation during
  that check writes no record for the older seal, and a later generation's
  rebuild is not refused by an older promise. No
  existing frame changes, and nothing starts a seal yet.
- The hybrid side of a shard's switch to Raft: a copy promises the seal on
  disk, the seal leader appends the record at the base naming its start and
  the digests of the shard's log and its dead-letter and group-cursor logs,
  and a follower acknowledges only once its own copy matches and the record
  is on disk. A voter's start checks the side logs and the record's payload
  too (#2242). Nothing seals a shard yet.
- A Raft member can start on a shard directory the hybrid wrote, from the base
  a switch records: the copy checks the base and its digest, cuts what lies
  above it, and starts with the log purged through it and a vote at its term,
  so the first election is above every generation the hybrid used and no
  record below the base is rewritten or read as an entry (#2242). Nothing
  seals a shard yet, so no shard switches.
- The Raft engine has its leader lease (#2249). A `Leader` write is acknowledged on the leader's log while a majority answered within the lease (1.5 s) and waits for its commit otherwise; the publish path does not use it yet (#2436). A member gives the lease up before openraft sees a message that ends its term, a transfer gives it up before it is asked for, a suspended broker refuses for one lease after it wakes, and a restarted member that may have promised a leader takes no vote and does not stand for one election timeout. A restarted leader and a sole voter promised nobody: they stand again as they start, but grant no other candidate a vote inside the hold. A held member grants one vote, to the leader its stored vote names when that vote is committed, so a group restarted whole has its leader back within one vote round when a follower is open before the leader asks. A paused VM (a hypervisor pause or a live migration's blackout) is not seen by the suspend check; `docs/per-shard-raft.md` states the assumption and what an operator can do. The config refuses a lease that could outlast a follower's promise under the clock drift bound. Behind the `raft` feature.
`felixctl node declare-dead` (`POST /v1/nodes/{node_id}/declare-dead`) records that a stopped broker's data directory is gone for good, under its storage id, for the Raft re-form to plan without it. The broker registers again only with a new data directory. Metadata level 42.
Brokers now report each Raft member's copy id through `POST /v1/nodes/{node_id}/raft-copy-id` once the copy is synced, with the stream incarnation of its group (`shard_incarnation`), and send it again until the shard's target names it. From metadata level 41 the control plane takes these ids for a shard that started on Raft, not only for one that switched from the hybrid, writes its target once every broker in the set has reported, and starts that shard's epoch-0 list of ordered targets with the first one. A report for another stream incarnation is refused (#2250).
The control plane can now build the re-form planner's record for a Raft shard from the shard's record: its stream incarnation, every broker placed in the epoch, every target ordered in it, and the floor and offset floor its leaders reported at that incarnation (`ShardAssignment::reform_record`). A floor from another incarnation is dropped, and a group whose record shows it past epoch 0 gets no record until re-forms write their bases. The epoch's seed voters are not recorded yet, so every plan stays marked. Nothing calls it until the re-form command lands (#2250).
- The re-form model covers written commits across terms, kept copies, power-cut rotation and two
  re-forms in a row (#2250). It checks the design before it is built: no offset is given out twice
  with another record, and the documented losses are the only ones.
The storage side of a Raft re-form's start: `raft_copy::start_copy` starts a voter at its base with a purged id, snapshot id and saved commit at the end of the gap, rebuilds a voter from a kept directory (segments copied under temporary names, then renamed in), cuts a voter's uncommitted records past the base (committed ones only with an accepted loss), empties a learner whose log is not a prefix of the base, reserves through the gap and checks both promises the vouch rule needs before it finishes (#2640). It runs under a `reform-building` marker that keeps the copy from opening, or being read by a plan, until it completes. A copy started this way reads as its base on the next re-form, and the plan's first index stays above the shard's reported `offset_floor`. Nothing calls it yet (#2250).
The storage side of a Raft re-form's plan: a kept copy now records why it was rotated (`rotated-by`, only a log below its mark is a power cut), the `raft-epoch` file format is defined, and `raft_copy::plan_reform` computes the next epoch's base, voters and first index from every reached copy by the rule the formal model checks: keys by (epoch, term), each copy vouched up to its saved commit, the floor, or its whole log when its last key is the highest seen, capped per epoch, with the group marked when a restore or a dead broker could hide a newer vote. Nothing calls it yet (#2250).
- The simulator can lose unsynced bytes: `FELIX_SIM_POWER_LOSS=relaxed` cuts the power under brokers that do not sync before they acknowledge, and the restart sees a new boot of the machine and takes a new storage id.
  `FELIX_SIM_MAJORITY_CUT=1` cuts the power under several brokers in the same instant, and `FELIX_SIM_WIPE=1` empties one shard directory or a whole data directory while its broker is down (#2292, #2273).
  The `acked-on-some-disk` checker holds each to what it may lose, and the nightly sweep runs them as modes `relaxed-power-loss`, `majority-cut`, `majority-cut-relaxed` and `wipe`.
- The Raft group simulation can fail one member's flush (`RaftSimConfig::failed_flush`, #2300). The copy whose log it poisoned stops, and the run checks that its group reports the stop, that every shard still has a leader that acknowledges a write, that nothing acknowledged is lost and that the member's other shards keep serving.
- Per-shard Raft messages travel between brokers over the internal transport (#2314), behind the `raft` feature that no release enables.
  Two new internal kinds, `Raft` (57) and `RaftAnswer` (58), carry them in Felix's own byte layout, and only to a peer that offered the new `RAFT` capability (bit 23). A broker that does not run the group runtime never offers it, so it is never sent one, and frames between other peers are unchanged.
  The broker also counts dropped Raft timer checks in `felix_broker_raft_dropped_ticks_total`, and a nightly workflow measures what idle groups cost over the real transport.
The tail caches of a broker's Raft logs share one budget of 256 MiB (`RuntimeConfig::tail_cache_bytes`), on top of the 4 MiB each log already kept. Each log keeps its full cache while the total is under the budget. When the total goes over, logs that have not appended since the last eviction pass are emptied first, so thousands of idle groups no longer hold 4 MiB each, and busy logs are then trimmed to their newest records. A dropped cache is read from the segments. The new `felix_broker_raft_tail_cache_bytes` gauge reports the bytes held (#2339).
- A Raft log holds an exclusive `flock` on its directory while it is open (#2344).
  A second Raft open, from another process or the same one, fails as busy instead of writing beside the first.
A metadata snapshot is now streamed to a follower instead of sent as one buffered request. The follower answers a stale sender and refuses a snapshot over `FELIX_RAFT_SNAPSHOT_MAX_BYTES` (1 GiB by default) or a second transfer while one runs, before reading any data. The data is written to `raft-snapshot.recv` as it arrives, and a transfer fails only when no bytes move for 30 s, not after a fixed 60 s. The framing, cap, install slot and timeouts are in `felix-storage` for every Raft group on the segment store (#2364).
A shard on Raft now carries an offset floor (`raft_floor`), per stream incarnation, at metadata level 38. `offset_floor` is the highest committed index its leaders reported in any reform epoch, and `epoch`, `index` and `term` are the exact last committed log id of the current epoch. Brokers report it through `POST /v1/nodes/{node_id}/raft-floors`, one batch per broker. The floor only rises, is kept per stream incarnation and reform epoch, survives snapshots and export/import, and a placement write at the same incarnation keeps it. A bad entry is skipped without failing the batch; a control-plane member below level 38 refuses the whole batch with 409. Nothing reads the floor yet (#2402).
- The nightly `Raft idle groups` workflow has a write burst step that reports
  what Raft members keep resident after their leaders were busy: memory at the
  end of the burst and after a settle delay, as RSS (#2415).
- Shard assignments carry `placed` (#2419): every broker the control plane
  has placed for the shard's group in its epoch, removed ones included. A
  broker is added by the write that first names it and never removed, so the
  per-shard Raft re-form command can read every disk that may hold
  acknowledged records. Started by a shard's first assignment; under the Raft
  metadata store it needs every member at metadata level 31.
  Restoring an export into a Raft metadata store now also needs level 31:
  the leader refuses an import until every control-plane member is upgraded.
- On a Raft shard (`FELIX_SHARD_ENGINE=raft`) a publish to a `Leader` stream is acknowledged once it is on the leader's log, while the group's leader lease holds (#2436). Outside the lease it waits for its commit, as every publish to a `Quorum` stream does. Subscribers get the record at its commit either way. A record acknowledged this way is lost if the leader is replaced before it commits, which is the `Leader` level's contract. `FELIX_SHARD_RAFT_LEASE_MS` (1500 by default) sets the lease; `0` turns the early acknowledgement off, for hosts whose VMs can be paused. `raft::RaftEngine::publish` takes an `AnswerAt`, and `felix_broker::ProposedPublish::answer_at` answers a publisher before its batch commits. A `Leader` publisher that gets ahead of the commits (256 batches of the stream uncommitted, or one waiting longer than a quarter of the publish timeout) waits for its batch's commit, so slow followers slow it down instead of ending in `ProposalsStalled`.
A Raft control plane records a random group id when its metadata group forms. A broker with durable storage stores the group id it first served under in `controlplane_group` in its data directory and refuses to start, or to apply any snapshot or change-feed page, when the control plane names another one. A directory that holds data from before the record adopts the group when the control plane was upgraded in place (`adopts_existing`), and is refused when the control plane was created fresh: restore the control plane's export (one taken before group ids existed also lets such a directory adopt), or wipe the broker if there is none. Stream and cache creates answer 503 `not_ready` until the group has recorded its id. Upgrade every control-plane member before the brokers. New `GET /v1/cluster/identity`; every snapshot and change-feed page carries an optional `group_id` (#2438).
The control plane keeps each broker's per-shard Raft root sequence: the heartbeat carries an optional `root` (storage id and last synced sequence), the control plane stores the highest per broker for that storage id at metadata level 33, and `GET /v1/nodes/{node_id}` returns it as `root_sequence`. `felix_replication::raft::open_root` opens a data root through the restore gate with that copy, rotating a root that is behind it (the broker then stops and records its clean stop under the new id, so its restart registers under it without rotating again; a root under any id the run did not register stops the broker the same way) and holding one nothing vouches for (`felix_broker_raft_root_held` is 1 meanwhile). Every storage id rotation now starts the root's Raft mark log over. New `felix-broker rotate-storage-id`, run with the broker stopped after restoring a snapshot of its data directory (#2441, #2303). The broker now opens every Raft member through that gate and as a copy of its shard directory (`GroupRuntime::open_copy`), so a directory that may not keep its copy id comes back as a new member; the broker that forms a group asks the others for their copy ids; and a shard directory with a Raft log and no copy file, which only builds from before this wrote, is refused instead of rotated (remove it, or delete and recreate the stream).
`commit` and `commit_if` work on a stream shard that runs on Raft (`FELIX_SHARD_ENGINE=raft`), with the default engine's guarantee: the event and its state updates apply at one offset on every member, or not at all. A commit is one Raft entry stored with the commit mark, so each member's state view is fed from what the group committed and rebuilt from its own log after a restart. A commit is answered once its state is readable, and `state_get` on a Raft shard confirms leadership with a read-index round and waits until the state view holds everything committed at that point, so it never misses a commit whose event a reader can already see. The entry has its own tag (8), which an older build refuses, so a cluster accepts commits on Raft only once it finalizes the new fleet feature `raft_atomic_commit` (needs `atomic_commit`); until then a commit to a Raft shard is refused with `invalid_request`. A `commit_if` refused at its append consumes one offset, as a refused `publish_if` does on Raft (#2446).
Consumer groups are served on Raft stream shards once the cluster finalizes the new fleet feature `raft_consumer_groups`, which new clusters start with. Every group operation confirms the leader's term by a read index, each group write is a Raft entry proposed at that term and answered once applied, and a leader that stops leading a shard drops its claims, so the next leader hands what was in flight out again at once, without waiting out the visibility timeout (#2644).
The storage format and the Raft wire can now hold a consumer group's writes on a Raft stream shard: a group record (kind bits 31, 30 and 29, segment format v9 only, written only by a Raft log) whose payload is a group entry naming the group, the operation (advance, dead letter, redrive, finish redrive, discard, seek, delete) and the group's creation token, and a Raft entry tag (9) that an older build refuses. Nothing writes either yet: consumer groups on a Raft shard stay refused until the fleet finalizes the new `raft_consumer_groups` feature, which no build reports yet (#2446).
Every member of a Raft stream shard now folds the shard's consumer-group writes into one group table (cursor, dead letters and redriven records per group), keeps it across a restart, and carries it in the stream snapshot, ready for the stream snapshot installs that log purging will bring. Consumer groups on a Raft shard are still refused until the fleet finalizes `raft_consumer_groups` (#2446).
A stream shard that runs on Raft (`FELIX_SHARD_ENGINE=raft`) stores record keys and headers, and the publisher id when `publisher_principal` is finalized, in its log entries, so a follower's subscriber, a restarted member and history reads get them back. Such a record travels as a new Raft entry tag (7), which an older build refuses, so a cluster accepts headers on Raft only once it finalizes the new fleet feature `raft_record_headers` (needs `record_headers`); until then a publish with headers to a Raft shard is refused with `feature_not_enabled` and nothing is written. A lone broker takes them from the start (#2446).
- A durable stream shard on Raft (`FELIX_SHARD_ENGINE=raft`) takes idempotent publishes (#2446).
  The producer id and sequence are stored in each entry, so every member's log knows each producer's place. A batch sent again after a leader change is answered with the offsets it first got and is not written a second time. The refusals (`sequence_gap`, `unknown_producer`, `sequence_expired`, `sequence_reused`) are the hybrid's.
A stream shard that runs on Raft (`FELIX_SHARD_ENGINE=raft`) now takes Kafka produce and MQTT publish, with the same answers and errors as the default engine. An idempotent Kafka producer's records are written one per batch at their own sequence, as the default engine stores them, so a re-send lands once across a leader change; until the cluster finalizes `raft_record_headers`, a Kafka produce with keys or headers to such a shard is refused with `INVALID_RECORD` rather than having them dropped, and counted in `felix_kafka_produce_refused_total{reason="record_headers_not_finalized"}`. A broker that runs Raft shards sends each MQTT message as its own batch (#2638), and waits out an election on a shard whose group it is a member of rather than refusing a message `not_owner`; a refusal waiting cannot change is answered at once. Before, both were refused (`INVALID_REQUEST` for Kafka, `PUBACK` 0x83 `raft_stream` for MQTT), and the `raft_stream` refusal reason is gone (#2446).
`publish_if` works on a stream shard that runs on Raft (`FELIX_SHARD_ENGINE=raft`). The leader's log decides the condition at the index the entry lands at, and followers copy what it stored: the record when it is the expected offset, a blank entry otherwise. So on Raft a refused `publish_if` consumes one offset, a gap readers skip, and `offset_mismatch` names the tail past it; on the default engine a refusal consumes none. A conditional publish on Raft carries one record, and either answer comes at the commit. The conditional entry has its own entry tag (5) and the wire layout stays 5, as defence-in-depth: leaders replicate entries read back from their log, so it is not sent today, and a member on an older build would refuse it rather than store the record unconditionally (#2446).
`trim_before` works on a stream shard that runs on Raft (`FELIX_SHARD_ENGINE=raft`), answered as on the default engine. The trim is one Raft entry, conditional on landing at `expected_offset`; every member applies its floor from the log once it commits, after a restart too, and writes the `head-trimmed` marker before storing it. A Raft log deletes nothing below a floor, so a trim on Raft frees no disk, and a follower may serve below the floor until it hears the trim commit. The entry has its own tag (6), which an older build refuses, so a cluster accepts Raft trims only once it finalizes the new fleet feature `raft_head_trim` (needs `head_trim`); until then a trim on a Raft shard is refused with `feature_not_enabled`. A trim refused at its append consumes one offset, as a refused `publish_if` does on Raft (#2446).
- The nightly simulation sweep runs 250 Raft group seeds a night in two new
  modes, `raft` and `raft-clocks`, and `task sim:raft-replay` runs one such
  seed the way the sweep does (#2450).
- On a Raft shard, a broker whose member follows a known leader now serves
  subscribes from its own log, up to what it has committed, instead of
  redirecting them to the leader (#2454). Offsets match the leader's. A member
  with no known leader refuses subscribers, and a resume offset past a
  follower's log is redirected to the leader. `felix_broker_raft_shards_led`
  counts the Raft shards a broker leads.
The control plane records the cluster's shard engine (`FELIX_SHARD_ENGINE` on the control plane, `hybrid` by default) once, when its metadata group forms, and a broker running a different engine refuses to start (#2459).
- A Raft stream shard's log now records each record's place in its idempotent batch, and a batch cut short by a leader change is finished by its re-send instead of being written again (#2524).
  Storage format v9 gains the batch piece record (bits 31 and 30, a 24-byte tag) and the `producers` snapshot moves to version 4, which keeps cut batches; versions 1 to 3 are still read. A re-send of a batch the log cannot account for (its first record purged, all of it purged, a record missing in the middle, or past 4096 cut batches) is refused with `sequence_expired`, including a producer's first batch, which is no longer taken as new.
  Forgotten batches are also saved, flushed, in `producers.forgotten` before a purge or a reset removes anything, so a restart without a snapshot, a truncation or a reset still refuses the re-send; a later record of the producer no longer lifts the refusal, a purge past a later batch does. A re-send whose start differs from the records the log holds is refused with `sequence_reused` whatever the client's reuse mode. A Raft message between brokers is layout 5 (the piece entry); a build on layout 4 and this one refuse each other's messages.
- **Idempotent batches of several records on a Raft stream shard.** A Raft shard no longer refuses a new idempotent batch of more than one record. The batch goes to the group as one write, so a lapsed lease takes all of it or none, and a batch that a leader change cut short is finished by its re-send and answered from its first record's original offset. A re-send of a batch held whole is answered with its offsets and not written again (#2524, part of #2446).
The control plane keeps a placement incarnation. Every metadata import raises it one above both the incarnation it replaces and the backup's (metadata level 35), so restoring the same backup twice, or an older one, never reuses one. The heartbeat answer carries it as an optional `placement_incarnation`; a broker with a Raft data root open syncs it to `raft-placement-incarnation` in the root before a later heartbeat reports it, and the control plane keeps each broker's acknowledgement. `ControlPlaneStore::placement_acked_by` says whether every broker named has acknowledged the current incarnation; Raft target writes and copy deletes are to wait for it once they exist (#2529).
- Retention applies to Raft stream shards. The shard's leader reads the stream's control-plane `retention`, or the
  broker-wide `FELIX_DURABLE_RETENTION_BYTES` and `FELIX_DURABLE_RETENTION_SECONDS`, and proposes a head trim to the
  segment boundary they name, so every member hides the same records. The trim is not conditional on the tail, so a busy
  shard's publishes cannot keep refusing it. It needs the fleet to have finalized `raft_head_trim`; a pass that cannot
  trim counts `felix_broker_raft_retention_trims_refused_total`. The records stay on disk until Raft logs can purge
  (#2602). Raft logs no longer offload.
A Raft stream shard frees the disk below its head trim (#2602). Once the fleet finalizes the new feature `raft_stream_purge` (needs `head_trim` and `raft_head_trim`; a new cluster starts with it), each member writes a stream snapshot below its floor and purges its log up to it, and a leader never purges past a member it still has to feed from the log. A member that fell behind a purge installs that snapshot, but only when every entry it skips is below the floor the snapshot carries, and it keeps the higher of its own floor and the snapshot's across restarts, in a raise-only `raft-floor` file. A re-formed copy starts at the highest floor any copy it read holds, so a re-form never serves below a purged floor. A build that predates this refuses the purge snapshot by its magic, which is why the purge waits for the whole fleet.
- `felix_storage::raft_copy` reads what a re-form needs from a broker's copies of a shard without opening them: the first index a new epoch may give out, above the base, the stored offset floor and every `raft-reserved` in the shard directory and its kept directories, and for each kept directory the commit it can vouch for, its saved commit cut to the last entry that decodes the way an open cuts it, or its purged id if that is higher. Nothing calls them until the re-form command is built, and `raft_written_commit` stays unreported until then.
- A Raft log on a `periodic` or `none` broker whose run rotates its storage id after a crash can count an entry once it is written: the copy's `raft-reserved` is raised and synced first, and `flushed` and the log mark still wait for the fsync. A broker opens its Raft shards that way only once the fleet has finalized the new `raft_written_commit` feature, which no build reports yet. A snapshot syncs such a log before it is stored, a failed fsync wakes the flushes waiting on it, and every Raft log open fails on a damaged `raft-reserved`. Such a log raises the reservation over what it already holds when it opens, and a Raft member log that fails to close keeps the broker from recording a clean stop.
A shard on Raft now carries `raft_ordered` at metadata level 39: every distinct target the control plane ordered in the group's current epoch (at most 64), started when the switch to Raft is recorded and added to in the same write that stores each target. Set changes and counter bumps keep it; a new epoch or stream incarnation replaces it. A list from another epoch, one past the cap, or a shard that switched below level 39 reads as unknown, so the re-form stays marked (#2637).
The Raft vs hybrid parity matrix is a command: `task perf:raft-parity` builds one binary, runs single node and RF 3 cells for fsync on_commit, Quorum periodic and Leader periodic (batch 1 latency and batched throughput), leader-kill recovery, Kafka produce, MQTT publish and consumer fanout on both shard engines, and writes `results.md` and `results.json` with per-cell mean, spread, Raft/hybrid ratio and a PASS/FAIL against the measured noise. `felix-loadgen` gains the `failover` and `mqtt-publish` scenarios (#2646).
The Raft parity matrix gains read cells, `rf3-kafka-tail`, `rf3-resume` and `rf3-follower-tail`, and `felix-loadgen` gains the `resume` scenario and `subscribe --direct` to drive them (#2668).
Raft re-form: a broker's survey answer for a shard (`felix_replication::raft::reform_report`) reads the voter sets of every membership of the group's epoch from each copy's log entries and its snapshot, so a membership a purge moved into the snapshot still counts. Nothing calls it yet; the re-form command does (#2250, #2689).
- A Raft shard held back because placement names fewer brokers than the stream's replication factor now warns once per placement generation and is counted in `felix_broker_raft_shards_short_placement`. Creating a durable stream whose replication factor exceeds the registered brokers returns a `warnings` field in the response and logs a warning; the stream is still created (#2695).
The Raft parity matrix records broker CPU per 1000 messages on every cell and gates Raft within 10% of hybrid, and gains `rf3-mqtt-lat` and `rf3-mqtt-tail`. `felix-loadgen` gains `mqtt-subscribe` and a `--rate` for `mqtt-publish` to drive them (#2706).
`stream_shards_view` can say what an acknowledged publish to a stream means: when the ack is sent (`ack_at`: `enqueue` or `write`), who holds the record (`copies`: `leader` or `quorum`) and how the log is synced (`fsync`: `none`, `periodic` or `on_commit`). Negotiated with the extended feature bit `FEATURE_ACK_DURABILITY` (`0x100` in the second word), so a client that did not offer it gets byte-identical frames. Rust: `Connection::stream_ack_durability`, `Client::stream_ack_durability` (#2735).
A broker that runs Raft shards runs its durable cache shards on Raft groups too: puts, gets, conditional writes, deletes and counters, local or forwarded, are served by the shard's group with the same answers as the default engine, and survive the loss of the leader. A cache's `replication_factor` now reaches the broker from the control plane. A keyed cache watch is not served on a Raft cache shard yet (#2792).
The control-plane API can require client certificates. `FELIX_CONTROLPLANE_TLS_CLIENT_CA` (config file `tls.client_ca_path`) refuses the TLS handshake to a caller without a certificate from that CA, and `FELIX_CONTROLPLANE_TLS_CLIENT_CERT_BIND_SUBJECT` (`tls.bind_subject`) also requires each bearer token to name the principal the certificate was issued to; token exchange binds the principal it resolves, or its `actor_token`'s gateway. Brokers present a certificate with `FELIX_CONTROLPLANE_CLIENT_CERT` and `FELIX_CONTROLPLANE_CLIENT_KEY`, felixctl with `--controlplane-client-cert-file` and `--controlplane-client-key-file`. Both are off by default, so existing deployments are unchanged. The metrics listener's `/ready` now runs the same check as `/v1/system/ready`, and the Helm chart probes it and `/live` there, with new `controlplane.tls.clientCaSecret`, `controlplane.tls.bindSubject` and `broker.controlplaneClientCert` values.
- The control plane's Raft peer token can be rotated with no outage (#2813).
  `FELIX_RAFT_PEER_TOKEN_NEXT` and `FELIX_RAFT_PEER_TOKEN_PREVIOUS` are accepted on inbound
  peer requests and never sent, so the rotation is three rolling restarts.
  `felix_meta_raft_peer_token_accepted_total{token}` shows when the old token is no longer used.
  The Helm chart reads them from the `next` and `previous` keys of the peer token Secret.
  The two optional Secret references change the control-plane pod template, so upgrading the
  chart rolls the members once, as the new image does anyway.
- An identity provider issuer can carry its public keys inline (`jwks`, several keys for a rotation) instead of a
  `jwks_url` or discovery, and the control plane then never fetches for it. Per issuer, `single_use_jti` refuses a
  replayed `jti` until its `exp` (needs a lifetime bound of at most 600 s; held in memory per issuer per control plane replica, so single use holds per replica) and
  `max_token_lifetime_seconds` refuses a token whose `exp - iat` is larger. The new fields need metadata level 43
  (#2836).
`FELIX_NODE_ROLE=internal` marks a broker that holds no tenant shards. It registers the label `felix.dev/node-role=internal` with the node, and placement never gives such a node a stream or cache shard: not at creation, balancing, failover or restoring a lost copy. An operator move onto it is refused with `internal_node`, and a shard already on it is moved off (#2840).
The role is kept once recorded: a broker registering again without it is refused, a label edit cannot drop it, and `PATCH /v1/nodes/{id}` with `internal` (cluster-scoped `node.manage`) is the only way to change it. A broker registers as internal only once every control-plane member supports the role (metadata level 44).
- A Raft copy's directory can hold a reservation file, `raft-reserved`, and a rotation carries the highest reservation it replaces into the new copy. A kept copy reserved past the current one is not reclaimed. Nothing takes a reservation yet; it is the first step toward committing on a written majority on `periodic` and `none` brokers.

### Changed
- Every TLA+ configuration in `docs/formal` is now model-checked in CI or listed with the reason it is not, and
  `task docs:evidence` fails on one that is neither (#2142). `FelixRaftPlacementPlacedTarget` gets a smaller twin
  without the client write, and a witness configuration for the placed transfer racing a target change (#2676).
- Per-shard Raft (behind the `raft` cargo feature, which no release enables): a membership
  entry now carries the version of the placement target it was made from (#2235). A stored
  membership is layout 2, and layout 1 still reads. A Raft message between brokers is layout 4,
  so brokers built before and after this change refuse each other's Raft messages by name.
  A build from before this change cannot read a layout 2 membership, so it cannot open a
  group's log written after it.
- Per-shard Raft (behind the `raft` cargo feature, which no release enables):
  `GroupRuntime::retarget` and `RaftEngine::retarget` take the term the target is told for. A
  group's leader acts only on a target told for the term it leads, so a new leader waits to be
  told again instead of acting on one an earlier leader held (#2235, #2591). A group stuck on
  transfers that do not land stays counted in `felix_broker_raft_membership_stuck` across the
  term each failed transfer ends.
- Breaking: 0.8 does not upgrade a 0.7 control plane's metadata. To move to 0.8,
  stop the cluster, start the control plane and every broker on 0.8 with empty data
  directories (a broker with a node token refuses its old one, #2438), and
  recreate tenants, namespaces, streams, caches and tokens. The
  control plane keeps its Raft log, vote and snapshot on Felix's own
  storage engine, in `store/` under `FELIX_RAFT_DATA_DIR`, instead of `raft.redb`
  (#2230, #2236). The log is fsynced on commit, a log id is a term and an index, a
  member's started mark is on disk before its Raft node exists, and openraft is at
  0.10.0 (#2225). redb is gone from the control plane. There is no conversion tool: a
  member that finds a `raft.redb` from 0.7 or earlier refuses to start and changes
  nothing. Peer routes move to
  `/internal/raft/v2`, so 0.7 and 0.8 members never form one group, and snapshots go
  to a peer as one streamed request. See the docs-site upgrades page, "Control plane
  metadata in 0.8".
- A control-plane member saves its committed Raft index at most once a second,
  which brings the 3-member p99 for small writes under redb's. After a crash it
  answers reads with 503 and stays unready until a leader has committed the end of
  its log, so its reads never show an older state than before the crash (#2236).
- openraft moves to upstream commit `30c947ef38` (#2335). An idle Raft member reserves 64-slot
  queues instead of room for 4,096 commands, and its resident memory no longer creeps up while it
  sits idle. The Raft memory test now runs in pull request CI. The control plane's state machine
  may now be handed several committed ranges in one `apply` call; entries still arrive in log
  order, once each.
The broker raises its soft open-file limit to the hard limit at start. Each held shard keeps up to six files open, so the usual soft limit of 1,024 stopped a broker near 200 shards with "Too many open files". A broker whose limit holds fewer than 2,000 shards logs a warning with the number it does hold, and the new gauge `felix_broker_open_file_limit` reports the limit, and the sealed segments a broker keeps open are one cache for all its logs, sized by `FELIX_DURABLE_MAX_OPEN_SEALED_SEGMENTS` (default 1,024, at most a quarter of the open-file limit; a slot costs a descriptor and up to about 1 MiB of index memory) (#2351).
- The control plane's Raft peer listener now starts before the member's Raft
  node (#2365). Until the node runs, the member answers `standing` with
  `raft: false` if its store holds no Raft state, and 503 on every other
  peer route. `standing` gains `raft`, `node_id` and `member`. A first start
  needs every control-plane member on a release that reports `member`.
- openraft moves to upstream commit `5c3ad1bc2d` (#2415). A Raft member starts its client responder
  queue at 64 slots instead of 8,192, which drops about 320 KB of reserved memory per member.
- On a Raft shard, a `Quorum` stream under `Periodic` or `None` fsync now
  answers its publisher once a majority has written the batch, before their
  fsync, as the hybrid does (#2436). Under `OnCommit` it is still answered at
  the commit, and subscribers get the batch at its commit either way. Such a
  batch is lost only if a majority of copies each lose their unsynced tail,
  by a power cut or a failed flush. Stream reads stay bounded by the commit;
  `RaftEngine::confirm_read` waits until the leader has applied the answered
  batch and refuses a read whose shard closed during that wait, but no stream
  read calls it yet.
- A re-send of an idempotent batch of several records on a Raft shard now reaches the shard's log through a client's publish. One the log holds whole is answered as a duplicate, and one a leader change cut short is finished and answered from its first record's original offset; its records are then not one run of offsets. The check runs at the producer's turn. A sequenced forward between brokers cannot reach a Raft owner yet (#2570).
- A Raft shard on a `periodic` or `none` broker no longer fsyncs its log on every commit. Every build now reports the `raft_written_commit` fleet feature and a new cluster finalizes it, so the log counts an entry once it is written and covered by the copy's reservation, and fsyncs on the broker's periodic schedule like the default engine (once a second on a `none` broker, so its flushed position still moves). Votes and terms are still synced before a vote is answered. An upgraded cluster keeps fsyncing on commit until an operator finalizes the feature, and once finalized no broker may be downgraded to a build without the reservation file.
Tests now show retention freeing disk on every member of a Raft stream shard once the fleet finalizes `raft_stream_purge`, including a member cut off past the purge that catches up from the snapshot holding no more than the others, in-process and across real broker processes (#2602).
- Under `raft_written_commit`, a Raft leader on a relaxed broker no longer
  asks followers on relaxed brokers for a written report: their append
  answer already comes at the write and counts toward the commit, so the
  follower skips the marker sync and the `Request::Written` message.
  Followers that fsync before answering still report, and a leader that
  fsyncs first still asks every follower (#2612).
The Raft engine takes cache and counter writes from the broker (`RaftEngine::write_cache`), with or without a client producer id; a write that names none is applied at most once per call, with no retry guarantee. Groundwork for routing cache shards to Raft (#2774).
- openraft moves to upstream commit `a8d0092bc8`, which adds conditional batch writes
  (`client_write_many` takes a `WriteOption`, openraft#2321).
- openraft moves to upstream commit `bc383014`, which times elections and heartbeats on
  deadlines instead of a ticker (openraft#2343, openraft#2378) and fixes futures held twice
  in the runtime (openraft#2400). Shard groups keep openraft's election timer off until
  the node ticker sees a member's leader is gone, so idle groups are not deposed between
  their slow heartbeats. The chrono-tz advisory ignores are gone with openraft's chrono
  dependency.
- A Raft shard's publish task hands openraft each drain of term-bound batches as one
  `client_write_many` call with `WriteOption::expect_leader`, instead of one conditional write per
  record. openraft admits or refuses the call whole, so a lapsed write lease can no longer leave a
  batch with a hole in it, and no other write lands between a batch's records.
- A Raft shard's first leader is now the broker placement names, not the broker that formed the group. Before, the lowest broker id formed and led every group of its sets, so one broker took every write.
- Raft shard leaders now follow placement. The member that leads a group hands the leadership to the broker placement names once that broker is caught up, so leaders spread the way placement spreads them, return to a broker after it restarts, and move when placement moves a leader. Hand-overs are paced per group and per broker, and held while the group is missing a voter. New metrics: `felix_broker_raft_shards_led_off_placement` and `felix_broker_raft_placed_transfers_total`.
- The replication engine and the control plane now use openraft 0.10.1 from crates.io instead of a pinned git revision of its main branch (#2838).

### Removed
- Breaking: the control plane's Postgres metadata backend is gone (#2167). Raft is
  the one production backend and `memory` stays for tests and local runs. A control
  plane started with `FELIX_CONTROLPLANE_POSTGRES_URL` or
  `FELIX_CONTROLPLANE_STORAGE_BACKEND=postgres` now refuses to start, and a
  `postgres:` block in the config file is rejected, rather than falling back to an
  empty in-memory store. There is no migration: Felix is alpha, so stand up a Raft
  group (`FELIX_RAFT_NODE_ID`, `FELIX_RAFT_DATA_DIR`, `FELIX_RAFT_PEERS`) and recreate
  tenants, streams and caches. `felixctl controlplane migrate` (nothing writes a snapshot file any more),
  `--controlplane-bin`, `FELIX_CONTROLPLANE_BIN`, the
  `FELIX_CONTROLPLANE_POSTGRES_*` tuning variables, the 503 `busy` answer and
  `task pg:up`/`pg:down`/`pg:sweep` are removed too. The Helm chart's default
  backend is now Raft with three members, and `ci/postgres-values.yaml` is gone.
Removed the unused `raft_copy::first_free_index`, which padded only above the base, the floor and the reservations on one broker. A re-form takes its first index from `ReformPlan::first_index`, which also covers every earlier epoch's first index and every record a copy of the incarnation holds (#2305).

### Fixed
- A failed fsync or directory sync on a log's state files (the ballot, the replica set, the replica state, the generation history), on a seal or a rollover's index or directory entry, or on a retention removal now poisons the log, as a failed segment flush already did (#1998).
  Later operations on it fail with the new `StorageError::Poisoned`, the commit offset is no longer retried after a failed flush, and a broker with a poisoned log answers `/ready` with 503 and a body naming each poisoned log and what stopped it.
  A restart on the same boot after a failed flush is not covered yet (#2308).
- A newly started broker sends its first heartbeat at once instead of an interval later (#2150).
  It no longer refuses every publish until the first lease arrives.
- A broker no longer holds every histogram sample until its metrics endpoint is
  scraped (#2152). The recorder kept one value per `felix_sub_conn_queue_depth`
  record, so resident memory climbed with each connection's traffic and the weekly
  soak failed its peak-RSS check. The broker now folds samples into summaries every
  five seconds, scraped or not.
  The control plane's recorder gets the same timer.
- A broker that stands for election and was cut off from the control plane
  before it heard the fleet finalize `lease_free_reads` no longer confirms a
  `Quorum` read on its lease alone (#2161). Its replicas could elect a
  successor without waiting out that lease, so the read could miss the
  successor's writes. Until it hears, a read there needs both the lease and a
  round of fences. Brokers that do not stand for election keep the lease alone.
- Writer generations (#2167): a record a sender holds in a segment older than
  v9 now travels as an unknown writer (generation 0) rather than the
  generation its history labels it with, so replicas whose histories disagree
  no longer halt a healthy follower below its floor. A v9 leader append is
  refused until the broker has recorded where its leadership starts. A
  follower that refuses a batch without writers is sent them from then on, so
  one that hears the `record_generations` finalize before its leader does not
  stall.
- An empty, comment-only or `---`-only YAML config file still loads as "no
  settings" after the serde-saphyr 2.1 upgrade (#2191). The new parser reads such
  a file as a null document and refuses a struct, so the services and the client
  now treat it as an empty map before parsing.
- The simulator's `torn-tail-repaired` check no longer fails on a clean log (#2195).
  The simulator's own read of a stopped broker's disks no longer counts as the open that owes a repair, and a power cut that keeps only whole records of a multi-record append is no longer held to one.
- A range read whose byte budget refuses a record now ends there. It used to go on to the next segment and could return that segment's first record, leaving a hole where the refused record was: a skipped event in a history replay, shifted offsets on a follower (#2218).
- `DiskLog::save_vote` now takes a committed vote for another leader in a term the log already voted in uncommitted. A candidate that lost an election follows the winner this way, and the log refused it before, which stopped the member (#2231).
- A Raft log now refuses to open under any fsync mode but `FsyncMode::OnCommit` (#2248). Under the other
  modes a member would acknowledge an entry before it was on disk.
- A Raft log now saves the vote of the leader a majority elected when it had voted for another
  candidate in that term (#2231). It refused that vote before, which stopped the member.
- A restart on the same boot after a poisoned log no longer keeps the bytes of the failed flush (#2308). A poisoned log leaves a marker with its last synced point and the run's fsync mode. If that run used `OnCommit` the next open cuts the log back to the point; under a relaxed mode it writes the bytes past it again so a sync really reaches the disk. Either way it writes the ballot, replica set, replica state and generation history again. A poisoned `OnCommit` run now also rotates the storage id on a same-boot restart. `/ready` for a poisoned log names the tenant only, as `/metrics` does, and tells the operator to reboot the host before restarting the broker.
- The Raft log refuses a purge more than one below a log's base, and reading the snapshot's covered id no longer waits for a snapshot write (#2270).
A failed sync no longer goes unrecorded outside a log's own files. A failed sync of a node record under the durable root (copy trust, the registration and other markers, the control-plane view, the stream incarnation markers) stops every later durable record under the durable root until the broker restarts, counts as a poisoned log, and is named on `/ready`. A failed sync of an offloaded copy, or after removing a retired shard's copy, stops offloading to that archive (logged and counted in `felix_storage_offload_failures_total`, not on `/ready`). A flush whose caller stopped waiting still poisons its log, and a crash after the poisoned-log cut but before the durable mark was rewritten now has the mark rewritten on the next start (#2309, #2299, #2483, #2357).
- A broker bounds how many of its Raft groups are in an election at once (`RuntimeConfig::max_elections_at_once`,
  `FELIX_SHARD_RAFT_ELECTIONS_AT_ONCE`, 64 by default, `0` for no bound), so thousands of groups that lose their leader
  together, or are formed together, settle instead of re-running elections whose vote saves outlast the timeout (#2317).
  The limit falls while elections are losing and vote saves are several times slower than one with the disk to itself,
  never below 8, and climbs back by the elections that won, at once while elections win and one place a second while they lose. No member is let in while the vote saves queued on the broker would take over a quarter of the election timeout to drain. Groups that took writes go first. A
  leader whose transfer is not taken stands again without waiting for a place. New gauges
  `felix_broker_raft_elections_in_flight` and `felix_broker_raft_elections_waiting`. The limit may rise to four times the bound while elections win and the save queue drains, and returns to the bound on losses.
- felix-sim reads the disks at the instant of a one-broker power cut, and no longer counts a record acknowledged during the cut as a copy the cut took from a disk that never held it (#2349).
  A later loss of that record's one remaining copy is now a finding instead of excused.
- The metadata store's lock holds up in three places it did not (#2355).
  Two first starts of one data directory no longer share `store.tmp`: the
  build runs under an exclusive lock on the data directory, and the second
  start finds the store built. The store's lock now lives as long as its log,
  so a clone of `store.log()` that outlives the store keeps the store locked
  while its flusher can still write, and so does a clone of
  `store.snapshots()`. A shutdown closes both, so a clone left over cannot
  append, vote, give up a generation, purge or install a snapshot after the
  lock is released. The crash tests wait for the committed
  id write with a bound and fail if it does not finish. `flock` on Linux NFS
  is emulated per process; the data directory belongs on a local disk.
- A metadata Raft member no longer answers for another member (#2365). Two
  addresses in `FELIX_RAFT_PEERS` that reach the same member, such as an IP
  and a DNS name for one pod, used to let that member's empty answer count
  twice on a first start, so a group could form without asking the member
  that held its data. `standing` now carries the answering member's id, and
  an empty answer or a reported metadata level counts only for that member.
  Every vote request, append, snapshot and `forming` record names the member
  it is for in `x-felix-raft-target`, and a member answers 503 to one meant
  for another id (`felix_meta_raft_peer_rejected_total{reason="target"}`).
Metadata Raft: a member that lost its volume no longer answers a leader of an older term. It forgot the terms it promised, so a leader the group had replaced could commit with it and lose an acknowledged write. It now answers no leader until every other member has reported its term, and then only a leader at or above the highest. Until then it counts toward nothing, so with one of three members wiped, writes need both others. A member that is withheld too answers that it is, and counts as answered, so two wiped members of five do not wait on each other. `standing` reports the member's term, or `withheld` (#2365). Past what the group survives, such as two of three members wiped, a wiped member now blocks instead of going on: the members that still report a term cannot prove which leaders are safe. It resolves when a withheld member finishes catching up. Otherwise, after `FELIX_RAFT_FLOOR_REPORT_AFTER_MS` (default 60 s) the member logs an error, sets `felix_meta_raft_floor_blocked` to 1 and says so in its readiness answer, and an operator can accept the lost members with the new `waive-lost` peer route, which takes the peer token and names each lost member.
- A first start of the metadata Raft group needs every configured member
  (#2371). Under `FELIX_RAFT_INITIAL_CLUSTER_STATE=new` an empty member
  formed the group when a majority of members answered empty and skipped
  the ones that did not answer, so two members that lost their volumes while
  the third was down formed a new group and the third's acknowledged writes
  were lost. Now every member must answer and be empty; an unreachable
  member, a 403 and an undecodable answer all block. For a machine lost
  before the group ever formed, `felix-controlplane raft form-without
  --data-dir <dir> --cluster-id <id> --slot <n>` lets the other members form
  without it, once.
- `FELIX_RAFT_PEERS` is refused when two ids share an address (#2371). One
  machine would answer for both, and a first start could form without asking
  the member the second id stands for.
- A metadata Raft member that loses its volume in a cluster's first moments
  no longer forms the group a second time (#2374). Before the first leader
  writes an entry every log is empty, so under
  `FELIX_RAFT_INITIAL_CLUSTER_STATE=new` a wiped member saw only empty
  answers, formed again and could vote twice in one term. Forming is now
  mark, record, vote: the member writes a mark to its own store, every
  other member records its id over the new peer route
  `POST /internal/raft/v2/forming`, and only then does it vote. A member that a
  peer has recorded and that holds no mark waits for a leader and catches up
  instead. A cluster's first start therefore needs every control-plane
  member on a release with the route; a group that already runs is not
  affected.
Revoking a principal now ends a subscription that is still replaying history, with the usual `revoked` error as its last frame. Before, a history-only subscription (an `end` below the tail) kept sending until `end`, and a resumed subscription replayed all of its history before the revoke took effect (#2381).
- A retried `GroupRuntime::close` waits for a member that is still stopping and returns `true` (#2382).
  It used to answer "no group" at once, so a caller could close the log while the member could still write.
Per-shard Raft: a copy stopped by a re-form `apply` that did not finish no longer stays stopped when its group elects without it. It never votes or serves from the stopped state, also after a restart; once it hears a leader commit past its last entry it rotates to a new copy id, keeps its old records as a kept copy, and rejoins as a learner that the group promotes once caught up (#2403).
On Raft, an append whose first record cannot cross a 1 Gbit/s link within the heartbeat now gets the deadline that record needs, so one large record no longer times out on every retry and holds back every entry after it. On Raft, a record over 32 MiB (the most one append carries) is refused before it is proposed with nothing written: an invalid, non-retryable error on the client protocol and `PUBACK` 0x83 `record_too_large` on MQTT (#2404).
- A Raft member whose inbound append or vote was answered after the listener's deadline now still restarts its election timer, so a slow core no longer leads to a needless election (#2405). Behind the `raft` feature.
- A metadata Raft member whose log directory
  was emptied no longer forms the group again (#2407). The forming mark
  lives beside the log, not in it, so the member kept its mark while its
  vote was gone, went on forming and could vote twice in one term. A member
  now records that it reached the vote before it first votes, and one that
  holds that record with a blank log catches up with a leader instead.
- The Raft engine's publish task hands on openraft's answers while it renews the write lease for the next call, so a refused publisher hears within one lease, not two. One call is bounded by record count as well as payload bytes, the task runs on the group's runtime instead of the first publisher's, and a publisher is told when its member is standing for election or its group's core has stopped (#2414). Behind the `raft` feature.
- A Raft copy that vouched for a record before its fsync now rotates after a power cut, whatever `FELIX_DURABLE_FSYNC_MODE` says (#2423).
  This applies once written acknowledgements are on: today the broker acknowledges a Raft write at its commit only (#2469), so no copy vouches yet.
  A copy tells its leader a record is written before syncing it, and a leader counts its own unsynced write, so a copy that kept its id after losing that tail could elect a leader without a record already acknowledged. Before the first such report the copy syncs a `vouched-unsynced` marker in its data root; from then on a machine crash starts the broker under a new storage id and its copies under new copy ids, and the old voter seat stays empty until membership changes exist.
  On Linux a process crash still keeps the id, in the run that first vouched too. A copy on `on_commit` that never vouched keeps its id, so a site-wide power loss on a cluster with every broker on `on_commit` keeps every voter. On `periodic` or `none`, or on an `on_commit` broker that followed a leader on a relaxed mode, every cut copy rotates and a shard that lost all its voters needs a re-form.
  A Raft copy closed and reopened in the same process after a failed flush now rotates even when its poison marker could not be written (#2475).
- The members of a Raft cache group hold the same cache values and counter
  sums however far apart their clocks run, including across a leader change,
  and a test now holds the state machine to that (#2434). Only the leader
  reads its clock, to stamp entries and to judge reads and expiry.
- The upgrade docs now say that a Raft control-plane member cannot be rolled back below a metadata level the group has used: once every member runs a release at metadata level 32, the group records its identity and a release before level 32 refuses the store. From 0.8 no release before level 32 reads the control plane's store at all (#2438, #2236).
A broker that started from its control-plane view on a data directory checked against a control plane with no metadata group (the in-memory one) no longer applies a new Raft control plane's catalog over its data. Before the first apply it now checks the directory against `GET /v1/cluster/identity`, so a group formed on an empty catalog refuses a directory holding data and the broker stops. A directory under the `controlplane_group_none` mark also stops the broker on any snapshot or change-feed page that names a group. A group that adopts the directory replaces the mark (#2438).
A broker with `FELIX_START_WITHOUT_CONTROLPLANE` on started from its control-plane view again when the control plane has no metadata group (the in-memory backend). The group check refused every such start because there was no group to record; a start that finds no group now records that it asked (`controlplane_group_none`), which is enough to start from the view later (#2438).
- Shard directories a Raft copy rotation moved aside are now deleted (#2442).
  They move into `.kept/` and go once the copy now in the shard directory has saved a commit past their last record, or when their stream is deleted.
  `felix_storage_raft_kept_copies` and `felix_storage_raft_kept_copy_bytes` report what is left.
  A group that has purged its log does not reclaim them yet.
  Directories that unreleased builds from main kept beside the shard directory as `<dir>.kept-<id>` are no longer found; delete them by hand.
- Reading a Raft shard member's status can no longer stop its log (#2447). `status` borrowed the member's log positions twice in one expression. An append that published between the two borrows left the caller and every later write of that member waiting on each other for good. Behind the `raft` feature.
- An unacknowledged publish to a shard on Raft (`FELIX_SHARD_ENGINE=raft`) is proposed to its
  group and delivered, like an acknowledged one (#2448). It was refused at the queue, by the
  hybrid's write fence, which never opens for a Raft shard, so its subscribers got nothing and
  the publisher was told nothing. An unacknowledged publish that is queued and whose
  write is not confirmed, on either engine, is now counted in
  `felix_publish_requests_total{result="unacked_failed"}`. A shard on Raft
  always answers a publish at its commit: `FELIX_ACK_ON_COMMIT=0` does not apply to it.
- A Raft group simulation seed now replays its run event for event when built
  with `--cfg tokio_unstable` (#2449). openraft's election timeouts come from
  a stream the simulation seeds, the node ticker visits groups in shard order,
  and storage's blocking work runs on the simulation thread. A broker still
  draws its timeouts at random.
- A publish to a Raft shard is written only while the broker leads the term the publish was admitted at (#2453). A broker deposed and elected again between admitting a publish and proposing it used to write the batch at the new term: it committed, the publisher got an error, and a retry could write the records twice. Behind the `raft` feature.
- A commit record whose operations are deletes of short keys now decodes. The
  decoder assumed every operation took at least nine bytes, so it refused such a
  record and the shard's state could not be rebuilt from its log.
- A broker running Raft shards reads the `engine` markers of shards placed
  elsewhere before its routing pass takes the lock that stream deletes and
  group forming wait on, so a slow or failing read usually no longer holds
  them up (#2465).
- A per-shard Raft copy whose log was poisoned (a failed flush, or a rollover or truncation that failed partway) no longer comes back under its copy id with the log cut back to its last sync (#2469). A restart rotates it: the directory is kept aside as it was left and the copy rejoins under a new copy id with an empty log, so it cannot vote without a record it had reported as written. Opening such a directory any other way is refused. Behind the `raft` feature.
- Per-shard Raft: a leader holds no lease while its newest membership leaves it out as a voter. openraft lets such a leader go on leading on the other voters' answers, and one of them could restart, lead a later term alone and lose writes the old leader acknowledged locally (#2498).
- A broker whose start rotated its storage id after a crash and then stopped before the new id registered (a port it could not bind, say) no longer comes back counting its directory as a lost copy (#2509).
  The control plane still names the old id, which `rotated-ids` already records as this directory's own. Counted lost, every copy on the broker answered fences as a non-voter, and a shard whose only other copy was the new leader could not open.
- `DiskLog::restore_to` now takes the replica-state lock before the segment lock, the order a set raise and a sealing append take them, so a restore running beside a set raise on the same log can no longer deadlock its storage (#2528).
- Frames the connection writer drops for a subscriber that is not keeping up now
  count as that subscriber's drops (#2531). They moved only
  `felix_sub_queue_dropped_total`, so `felix_subscribe_dropped_total`, the
  subscriber's dropped count in the subscriptions listing and the offset it
  resumes from after a lag all missed them. Each record is counted, not each frame.
  The lag note keeps the lowest dropped offset, since the writer can drop below
  a frame the queue already dropped. For a subscription that ends at a drop,
  the writer drops the rest of its frames after the first, so it never sees a
  hole and then later records.
- A read confirmed on a Raft shard now waits until the leader has applied the
  read index, and the reader takes its value after that (#2536). A `Leader`
  write answered on the lease could commit before the leader applied it, and
  a read in that window missed a write its client had already been answered.
- A shard leader sends a follower back from a cut what it missed within about a heartbeat, not after up to a second more (#2543).
  When a peer broker answers again after its calls kept failing, every leader on the broker retries its members there at once instead of waiting out openraft's retry delay. A group that opens late on a restarted broker is retried on its own member's first answer.
- A broker whose Raft restore gate rotated its storage id mid-run now keeps readmission credit for a lost copy at the next start. The directory records its last rotation in `last-rotation`, bound to the node's registration at that moment (`registered_at_millis` and incarnation, kept in the new `registered-at` record). The id counts as minted while the control plane names either id and every registration since came from this directory. A node deleted and added again, or one that registered from another directory in between, gets no credit. One registration from an older release, which writes no binding, still credits, since it ran from the same directory and id; credit stops at the second (#2546).
- A failed flush whose poison marker and run-record rewrite both failed, as on
  a full disk, no longer lets a process restart in the same boot keep the
  storage id. The run record is cut to nothing in place instead, which rotates
  the id on the next start (#2558).
A Raft stream shard's snapshot carries the cut idempotent batches a member starting after it must refuse by producer and sequence, read from the committed records below it, and a member that installs it saves them before it stores the snapshot. Stream members still refuse snapshot installs until the records below a snapshot travel too (#2242); once they do, a member installed past a cut batch refuses its re-send with `sequence_expired` like the members that purged it, instead of writing the start of the batch a second time (#2562).
- A Raft group with a member on a dead broker goes idle again: retrying the entry that member missed no longer keeps its leader heartbeating every 200 ms, and a stream shard's retries wait up to 10 s while the broker is down (#2567).
  With one broker of three down, the calls to it drop from about five a second per group to about 0.6. One group per dead broker keeps heartbeating it every 200 ms, and so does any group with an entry not yet committed, so a broker that comes back is still caught up within about a heartbeat.
- A Raft simulation seed runs the same twice again (#2567).
  The Raft ticker walks its map of peer brokers to start each broker's retries and heartbeats, and that map was hashed with std's random keys, so the walk order changed from run to run. It now uses the seeded maps the rest of replication uses, and the Raft simulation now seeds them: before, it never did, so even those maps took random keys there. Raft copy ids also draw from the seed under a simulator.
- A forwarded idempotent batch whose records carry no key-and-headers block
  can now be sent between brokers, as the new internal kind
  `PlainSequencedForwardPublish` behind the `PLAIN_SEQUENCED_FORWARDS`
  capability, so it reaches a Raft shard's owner (#2570). Before, the
  sequenced kind could not be encoded without a block, and one with a block
  is refused on Raft. A batch with blocks travels exactly as before.
- A reset or truncation that crashed partway no longer reopens with records
  and a generation history that disagree: old records with no history (which
  switched off the divergence check for them), a history over records the
  reset dropped, or a generation left past the new tail. Both now store a
  `rewind-pending` marker first, and an open that finds it finishes the rewind
  before the log is served (#2579, #2746).
An idle Raft leader no longer slows its heartbeats while a follower still waits at the short gap. An answer to a heartbeat naming the idle gap now counts only if no append naming the short gap was on its way to that follower, so a follower that stores the short gap last no longer stands for election with a healthy leader (#2595).
- Per-shard Raft: a leader's appends carry a send number, and a follower stores the heartbeat gap only from an append newer than the last one it stored. An append slow in transit can no longer overwrite a later idle heartbeat's gap and leave the follower ready to stand against a healthy idle leader (#2600). The Raft message layout is now 6, so a broker on layout 5 and one on layout 6 refuse each other's Raft messages during an upgrade.
A Raft stream shard's leader no longer keeps its whole log for a member that is down. Its purge below a head trim waits only for the members that answered it lately; one that comes back installs the purge snapshot and serves from the floor it carries (#2602).
- A member of a stream shard on Raft no longer serves a resume, cursor
  subscribe, tail subscribe, history page, stream read or Kafka fetch below a
  head trim the leader already answered (#2603). A follower first asks the
  leader for a read index and waits until it has applied it, a plain tail
  subscribe without event offsets included; a leader takes its commit index
  while its leader lease holds and runs its own read-index round otherwise, so
  a leader cut off from a successor that trimmed refuses the read instead of
  serving it. Either refuses the read as retryable
  if it cannot. The read index is a new Raft peer message, so it waits for the
  fleet feature `raft_follower_read`; until then a follower redirects such a
  subscribe to the leader. A new cluster starts with it finalized.
Deleting a node now removes it from the incarnation stamps of every held replica report, and a report stamps only the nodes its shard's assignment names. A node deleted and registered again starts at incarnation 0, so before this a report from its old process could count the new one as caught up when it registered no storage identity. Under Raft the delete clears stamps from metadata level 37 (#2619).
Raft shards: a shard whose every copy rotated (after `rotate-storage-id` on each of its brokers, a fleet-wide restore, or a power cut across relaxed brokers) is no longer formed again from empty logs at index 0, which gave out offsets already acknowledged. A copy whose kept copies hold log entries or a reservation refuses to count as blank, so the shard stays "not ready" until it is re-formed.
- A Raft shard member that cannot reach the others no longer raises its term at every election timeout, and no
  longer deposes the leader when it reconnects: shard groups now run openraft's pre-vote, and a member that still
  hears a live leader refuses a pre-vote even in an idle group (#2630).
A Raft shard copy now raises its `raft-reserved` reservation before an entry counts toward a commit in every fsync mode, not only under `periodic` or `none`, and every open raises it over the entries already on disk. A re-form can cut a copy back to its saved commit, below an entry it fsynced and counted, and pads only up to the reservations it reads, so an unreserved fsynced count could let it give a committed offset out again (#2632).

A rotation now writes `raft-reserved-carried` before it carries a reservation into a new copy, and only a copy with that mark and no entry reads as reached before, so a broker that dies during a new shard's first append no longer leaves the shard held. Data roots written by `main` builds between #2609 and this change must be wiped, or their Raft shards re-formed, before upgrading: their rotated copies have no mark.
Consumer groups on Raft stream shards keep their claims across a leader failover. A poll's claims and every extension are written to the shard's log before the consumer is answered, so the new leader hands a claimed record to nobody else, the holder can still extend and settle it, and `reclaim` takes it back from the new leader (#2644). A member that reclaims its own delivery after a restart no longer spends an attempt on it, on either engine (#2647).
- On a cluster with `shard_engine: raft`, control-plane placement no longer runs hybrid moves or failover on Raft shards (#2650).
  A balance pass, a drain or an operator move now names another member of the shard's set as placement leader in one write, so a drain of a broker that leads Raft shards finishes.
  A dead leader is renamed to a live member instead of being reported unplaceable, and an operator move to a broker outside the set is refused with `not_a_member`.
  A placement write that keeps a shard's set, such as a leader move, keeps its Raft target and copy ids.
- A shard that cannot open because the broker is out of file descriptors fails with an error that names the open-file limit (#2657).
  It stays unserved without being given up, `inspect` shows the error, writes to it are refused at once instead of waiting out the hold, and it opens on a later assignment pass once descriptors free up, while the other shards keep serving.
  A shard held for 60 seconds is reported to the control plane as failed to open (once), so it can be moved; the retries continue.
  This holds for every step of the open, including the ballot, the generation history and the generation-start record, and for Raft members.
  A Raft member no longer holds its group when it runs out of descriptors reading its kept copies.
  New metric `felix_broker_shard_open_file_limit_total`.
  The felix-replication and broker-service unit test binaries, felix-sim and the felix-cluster harness raise their own soft open-file limit, so their suites pass under the common default of 1,024 without `ulimit -n`.
A Raft re-form plan no longer drops a committed record that an intact, readable copy holds at the top term just because a broker is dead. The group is marked only when the brokers with unknown votes are a majority of some voter set of the epoch (the seed voters, every membership entry read, every ordered target), and the plan names that set (#2661).
Re-form plans count Raft voters by copy id, so a replaced disk's new copy never stands for the old voter's votes; a control-plane restore marks each shard's list of ordered targets lost (metadata level 40); a rotation carries the copy's `raft-epoch` into the new copy, and a current copy's vote counts only at the epoch it reads; a start takes the operator's `--accept-loss` and refuses a lossy plan without it (#2671).
A consumer group no longer hands out a dead-lettered record again after a leader change that lands before the cursor advances over it. A rebuilt group settles every dead letter at or above its cursor, and a seek clears the dead letters at or above its new position so they are delivered again, on hybrid and Raft shards alike (#2687). On a hybrid shard the clear counts only once the seek's cursor is written: a seek that crashes, fails or is cancelled part way leaves every dead letter listed and redrivable and the group where it was. The Raft seek fold change has no version gate, because Raft groups are unreleased and 0.8 starts fresh: a rolling restart of a preview Raft cluster across this change would diverge. On a hybrid cluster this applies once the fleet has finalized `group_cursor_dependencies`; until then a seek keeps dead letters and such a dead letter can be delivered again, as before.
A broker started with `FELIX_SHARD_ENGINE=raft` now checks the control plane's identity against its own engine. It used to compare it with the hybrid, so it refused a control plane running Raft and started under one running the hybrid, which never stores the target a Raft group forms on.
A broker forms a shard's Raft group only on the target the control plane stored, copy ids included, so the group's first voters are always on the epoch's ordered list that a re-form reads. A set the control plane never stored could lose its majority with no re-form source seeing it (#2688). A placement move while a form is asking no longer forms the old set. A broker with a stale control-plane feed still can (#2794).
A broker's shard watch now takes a Raft target the control plane stored in place at the shard's current generation, instead of dropping the change as stale until a resync.
A Raft broker re-reads shard assignments, backing off to 30 seconds, while the control plane withholds the target of a shard it holds none for, and resends a refused copy id as soon as the target is no longer withheld, so a gate that opens without a feed change no longer leaves a shard without its group.
An idempotent producer whose batches retention or a Raft purge removed altogether is no longer forgotten outright: its newest sequence is kept as a tombstone (up to 4096 per shard, in `producers.forgotten` and in a stream shard's snapshot data), so a re-send of its first batch on the native idempotent path is refused with `sequence_expired` instead of being written again. A build without tombstones refuses to open a Raft log whose `producers.forgotten` has them, and refuses to install a snapshot that carries them (#2699).
A Kafka producer's epoch is now part of its identity on both engines. A Java producer that bumps its epoch (KIP-360) and restarts at sequence 0 is written instead of being answered `DUPLICATE_SEQUENCE_NUMBER` and losing the batch, and a batch from an older epoch is refused with `INVALID_PRODUCER_EPOCH`. Kafka producers now also get producer tombstones: a forgotten producer's re-send is refused rather than written again. `InitProducerId` hands out 47-bit ids (#2702).
- A `Leader` publish on a Raft shard whose leader lease does not hold is answered where a `Quorum` publish would be,
  not at its fsynced commit (#2707).
- A Raft shard's only voter holds its leader lease without an answer from anyone, so a single-node shard answers a
  `Leader` publish once it is on its own log, as the hybrid engine does. The lease ends the moment a membership with a
  second voter is appended. `FELIX_SHARD_RAFT_LEASE_MS=0` still turns it off (#2707).
An MQTT connection without a credential to forward, such as one using `FELIX_MQTT_ANONYMOUS_TENANT`, is now refused at `CONNECT` with `CONNACK` 0x87 (3.1.1: 5, not authorized) on a broker that forwards and whose cluster lists more than one live broker, or has not yet read the node catalog after starting, instead of being accepted and closed at its first publish for a shard another broker leads. A single broker still accepts it. The broker logs a warning and counts the refusal as `credential_required`. A 3.1.1 connection closed because a publish was refused now logs a warning with the reason and the stream and shard. The `mqtt-publish` load generator connects with the tenant and token instead of anonymously, so it can publish to shards another broker leads (#2708).
The Raft parity harness no longer copies a client token onto the box it already sits on, which emptied it and made the MQTT tail cell connect without a token. `felix-loadgen` now refuses an empty `--token-file`.
The Rust client moves its long-lived publish and cache streams onto the token provider's renewed token. Before, a pooled stream kept the token it opened with, so a write the broker forwarded to the shard's owner was refused once that token expired, about 16 minutes after connect with default tokens. Each such stream now asks the provider at most every five seconds when it has a request to send, and if the token changed it finishes its in-flight requests and continues on a new stream authenticated with the new token. No wire change (#2736).
CI installs are pinned: Python tools come from hash-locked requirements files under `scripts/ci/requirements/` (`--require-hashes --only-binary :all:`), npm tool installs use exact versions and `--ignore-scripts`, workflow `cargo build` steps use `--locked`, and downloads are HTTPS-only with the released control plane archive checked against a pinned sha256. The Pages workflow grants `pages: write` and `id-token: write` to the deploy job only. Control-plane OIDC tests generate their RSA and EC keys at run time. The node credential refresh and token-file reads no longer block a runtime thread (#2738).
- A follower whose `epochs` file was missing, short or corrupt no longer keeps
  records past its commit offset uncompared. It sends the leader back to the
  commit offset, whatever the leader's generation, as it does when the history
  names an older generation. Records that agree cost one resend; a divergent
  one is refused, and the leader's rebuild of the follower (when its rebuild
  limits allow) drops it instead of leaving it under the leader's log. How far a resend has got is now
  tracked per log, so progress on a stream's group logs, or a cache's counters,
  no longer lets a batch skip the other log's uncompared records (#2757).
On a Raft cluster, cache shards (and the counters they hold) get a stored target again and form their groups. Since groups form only on the target the control plane stores (#2789), the control plane took copy ids only for stream shards that started on Raft, so a cache group never formed. It now takes them for cache shards with the same incarnation and replica-count checks.
With `FELIX_CONTROLPLANE_TLS_CLIENT_CERT_BIND_SUBJECT=true`, token refresh is now bound to the client certificate: the certificate must be issued to the refresh token's principal, or to the gateway it was minted for, or the refresh is refused with `401` and the token is not spent. Before, a stolen refresh token could mint access tokens from any certificate the control plane's CA signed. Refresh tokens issued before the upgrade get the same check. Binding off is unchanged.
- The Windows libfelix archives link from C again (#2846). They no longer need `windows.0.52.0.lib`, which only rustc's search path could find, so `cl ... felix.lib` failed with LNK1181.
- The Homebrew formula no longer sets a `version` the archive URL already gives, which `brew audit --strict` refuses.
- A broker with `FELIX_DURABLE_RETENTION_BYTES` or `FELIX_DURABLE_RETENTION_SECONDS` set no longer
  fails to open its Raft stream shards. A Raft log takes no retention bounds of its own, so the
  broker-wide bounds are left off it; its leader enforces them with head trims instead (#2602).

### Performance
- The Raft log adapter no longer spawns a task per append. One task per log waits for the
  group commit and answers every append that was waiting on it, in order (#2233).
- The Raft log adapter keeps the last 4 MiB of appended entries in memory, so a replication
  read of fresh entries does not read a segment. A truncation, purge or reset turns the cache
  off, so it never returns an entry the log no longer holds (#2233).
- Raft: reads of one shard share read-index rounds. One round is asked at a time, and it confirms every read that arrived before it was asked, instead of one round per read (#2329).
- Raft: an append to a follower carries up to 1,024 entries instead of openraft's default 300, so a follower behind by small records catches up in fewer round trips. `RuntimeConfig::append_entries` sets it (#2332).
- A Raft cache group builds its snapshot without holding apply (#2461): the state machine freezes
  its maps between entries without copying them and encodes them on a blocking thread, while
  entries keep applying to an overlay that is folded back once the build is done. A member that
  receives a snapshot parses it once, on a blocking thread, and installs the state it parsed (#2467).
  A snapshot due while the last build's overlay is still folding back is deferred rather than
  finishing the fold at once, and the fold runs a bounded chunk after each run of applied entries.
- A Raft cache group's expiry tick with nothing due no longer searches the expiring set, which removes a slowdown the snapshot overlay added at large key counts (#2565).
- A broker's Raft members batch their log marks: one synced write a second to the data root's
  `raft-marks` file covers every shard whose flushed position moved, instead of a synced write
  and a run-witness rewrite on every flush round of every member (#2576). At RF 3 with six
  shards, Quorum publish throughput rose 23% (fsync on commit) and 27% (periodic fsync), and
  batch ack latency fell by about a fifth. Vote marks are still
  synced before a vote is answered. A single shard directory, or a whole root in the same run,
  put back to a state no older than the last mark write (about a second) with no vote since is
  no longer detected; older restores still are (`docs/per-shard-raft.md`, "What this does not catch").
  A failed mark write stops the root's appends and votes. A mark write that hangs fails nothing:
  once the marks are five seconds old the root's appends wait for them (votes wait on the same
  writer) and resume when the disk does, so no ack is more than about six seconds ahead of its
  mark. `felix_storage_raft_log_mark_age_seconds` shows how far behind the marks are. A planned
  stop writes one last batch per data root. The exact mark is kept for tests.
- A publish on a Raft shard that is answered before its commit now finishes on the task that answered it,
  not on a new one (#2577). `FELIX_HOP_TRACE=1` prints how long a publish takes to reach each stage.
- A Raft follower handles each append and vote on the task that received it instead of spawning one per request
  (#2577). One the sender stops waiting for still finishes on a task of its own, so it still restarts the election timer.
- A write waiting on a Raft shard is woken only by the apply or flush that reaches it, not by every one (#2577).
  With 512 writes in flight, an advance no longer wakes all 512 to look and sleep again.
- A Raft append no longer copies its record list on the way into the log, and sizes its
  record vector once. A 64-record append allocates about 215 fewer bytes a record. A
  replicated (hybrid) follower storing a leader's batch skips the same copy (#2581).
- A `Quorum` write waiting for a written majority on a Raft shard is woken only by a report that can complete it, not by every follower report (#2581).
  300 waiting writes at five voters went from 16,470 looks to 300 in the test that counts them.
MQTT publishes on a broker that runs stream shards on Raft (`FELIX_SHARD_ENGINE=raft`) are batched again. A connection's queued messages go out as one batch whose messages each take a producer sequence of their own, and the shard's leader proposes them back to back without waiting for each commit, so a batch costs about one commit round trip instead of one per message. Each `PUBACK` is still sent only once its message is committed, and a message sent again across a leader change lands once (#2638).
- A Kafka connection's produces are pipelined: each claims its place in order as it is read and waits for its commit while the next request is read, with answers still in request order and at most 8 waited on at once. On a Raft shard this lifts single-connection produce from about one commit round trip per request (#2704).
- On a Raft shard, an idempotent Kafka producer's records for a partition are proposed to the group together, under one producer turn, instead of one proposal and one round through the group per record (#2704).
- MQTT on a Raft shard: a broker that is a member of the shard's group but does not lead it forwards a connection's batch to the leader in one forward instead of one message at a time, and the leader proposes the batch's messages in one proposal rather than one per message, on its own connections too. This was the main cost of MQTT publish on Raft (about a third of the hybrid's throughput with most publishes forwarded). The forward is a new internal kind, `RecordSequencedForwardPublish`, sent only to a leader that offers the `RECORD_SEQUENCED_FORWARDS` peer capability; older peers get one forward per message as before.

### Documentation
- Operations notes warn never to delete, empty or restore a single shard directory
  (#2376). A broker keeps its storage id and copy trust, so the empty copy can
  count in a promotion and lose an acknowledged write. Replace or wipe the whole
  data directory instead. Version 0.8 removes the hazard.

## [0.7.3] - 2026-11-19

### Fixed
- An idempotent producer told to follow a leader that had just died dialled it once per producer, one after another, and each dial waited out a full handshake. The dials now share one failure and give up after two seconds, so producers resume sooner after a failover without the control plane (#2871).

### Documentation
- Operations notes warn never to delete, empty or restore a single shard directory
  (#2376). A broker keeps its storage id and copy trust, so the empty copy can
  count in a promotion and lose an acknowledged write. Replace or wipe the whole
  data directory instead. Version 0.8 removes the hazard.

## [0.7.2] - 2026-11-12

Upgrade the control-plane leader last, or transfer leadership before upgrading it. A member that needs a snapshot recovers only once a 0.7.2 node leads.

### Fixed
- A metadata member that falls behind the control plane's purged log can catch up
  again (#2345). Each snapshot chunk had 200 ms to cross the network, so a snapshot
  of more than a few hundred KB never finished and the member stayed behind for
  good. The group kept working on the other two members, and losing either of them
  then stopped every metadata write. Chunks now get 10 s and are 512 KiB, and log
  batches are capped at 64 entries so each one fits inside the heartbeat interval.

## [0.7.1] - 2026-11-10

### Fixed
- A newly started broker sends its first heartbeat at once instead of an interval later (#2150).
  It no longer refuses every publish until the first lease arrives.
- A broker no longer holds every histogram sample until its metrics endpoint is
  scraped (#2152). The recorder kept one value per `felix_sub_conn_queue_depth`
  record, so resident memory climbed with each connection's traffic and the weekly
  soak failed its peak-RSS check. The broker now folds samples into summaries every
  five seconds, scraped or not.
  The control plane's recorder gets the same timer.
- A broker that stands for election and was cut off from the control plane
  before it heard the fleet finalize `lease_free_reads` no longer confirms a
  `Quorum` read on its lease alone (#2161). Its replicas could elect a
  successor without waiting out that lease, so the read could miss the
  successor's writes. Until it hears, a read there needs both the lease and a
  round of fences. Brokers that do not stand for election keep the lease alone.

## [0.7.0] - 2026-11-08

0.7.0 makes replicated shards sturdier and widens what a broker accepts. It also
contains everything in the two previews below. Replicas can elect a new leader
themselves while the control plane is down, and a broker restarted during that
outage can rejoin; both are opt-in, so nothing changes on a running cluster until
an operator sets `FELIX_INTERNAL_ELECTION=true` on every broker and finalizes
`joint_fence` and then `replica_election` (see "Failover without the control
plane" in the docs). A record can carry a key and headers (storage format 8, in
every client and the Kafka listener), a broker can take MQTT 3.1.1 and 5.0
publishes, a cache write can mint a lease token, and a stream's oldest records
can be trimmed at the tail a caller expects. Many failover, fencing and placement
defects found by the simulator and cluster tests are fixed.

Upgrading: read [Upgrading to 0.7](docs-site/src/content/docs/release-notes/upgrading-to-0-7.md)
first. Upgrade the control plane, then the brokers one at a time, then clients.
In Rust, rename `Client` to `Connection` and then `ClusterClient` to `Client`.
Lease-token templates take over braces in RBAC objects. Fleet features and
storage formats 7 and 8 do not roll back, so back up each data directory first
if you may use headers or head trim.

### Added
- A copy whose control-plane set names another storage id for it votes in no set until a set naming its current id is learned and it has caught up, and takes records only from the leader the control plane confirms (#1009, #1331). New shards and copies from before sets vote as before. Behind the `joint_fence` fleet feature. Every placement write now names each member's registered storage id (`member_storage_ids`, metadata level 22, Postgres migration 0039), so a wiped copy learns it from a move or a creation, not only from a failover. A wiped copy that is a learner refuses to open as leader and keeps its mark, which the `replica-set` file now records apart from a staged learner's (flag bit 2). Its group logs answer no fence until they hold a record of the re-admitting generation.
- Replicas elect a new leader themselves when a leader dies while the control plane is down (#1009). A follower that suspects its leader asks the set for a pre-vote, waits its place, writes its ballot and fences the set as a candidate; the other replicas then route to it, and the control plane adopts it when it returns. It runs only on brokers with `FELIX_INTERNAL_ELECTION` on, which now report `peer_election`, `joint_fence` and `replica_election`, once the fleet finalizes `replica_election` (after `joint_fence`). A shard leader now refuses a pre-vote against itself (#1815).
- `felix-broker inspect records` (#1077). Decodes the records around an offset of
  one shard in a data directory, offline and read-only: the offset, the time the
  record carries, its kind, payload size, where it sits on disk and whether it
  verifies, with payload bytes only on request (`--payload`, cut at 64 KiB each).
  `--damage` finds the first record that fails and centres the window on it. It
  seeks with the sparse index, which it checks rather than trusts, and a record
  that fails its checksum ends the read instead of failing it. Whether that is a
  torn tail or damage comes from the recovery plan startup runs, so it agrees
  with `inspect segments`. Use it after `inspect segments` names a position.
- A cluster member keeps what the control plane last told it about its own
  shards in `controlplane.view` in its data directory: the finalized fleet
  features, the shards' assignments, the addresses of the nodes they name, and
  their catalog entries (#1196). It is rewritten at most once a second while the
  control plane changes something. A broker started with
  `FELIX_START_WITHOUT_CONTROLPLANE` reads it when the control plane is down at
  a restart.
- A broker restarted while the control plane is down can rejoin its shards' elections, with `FELIX_START_WITHOUT_CONTROLPLANE=true` (off by default) (#1196). When the startup lookup finds the control plane down for `FELIX_CONTROLPLANE_STARTUP_WAIT_MS` (10 s by default), not refusing, and the data directory's control-plane view is this node's, under the storage id on disk, with `replica_election` finalized and every listed feature reported by this build, the broker opens its storage and starts from the view. It votes and follows its shards' leaders, but stands for election and serves clients only once it registers. Until then its listeners accept nothing, `/ready` stays not ready, and forwarded client requests are refused as retryable. When the control plane answers, the restore check runs first: a directory older than the node's last registration gets a new storage id, counts `felix_restored_directory_total`, and the broker stops before it registers. The first catalog snapshot then unregisters any stream or cache from the view it does not list, and keeps its data. A directory restored without deleting `storage-id` is caught only after it may have voted, so delete it, or use `felix-broker restore-point`, before starting a restored broker.
- The broker-wide byte budgets (`FELIX_SUB_QUEUE_MAX_BYTES_TOTAL` and the
  replay ring and cache watch totals) stay off by default (#1338). Measured on a
  CI runner they leave throughput unchanged but add queueing delay once the
  working set reaches the total, and no single size
  suits every machine, so the configuration reference now says how to size one.
  The manual `perf-env-ab.yml` workflow runs the fast benchmark subsets with
  and without any environment setting, to price a default like this one.
- The control plane can serve an API reference page, off by default (#1361).
  Set `FELIX_CONTROLPLANE_API_UI=scalar` to get it at `/api`, or move it with
  `FELIX_CONTROLPLANE_API_UI_PATH`. The page loads a pinned, integrity-checked
  Scalar script from a CDN and reads `/v1/openapi.json` from the same origin.
- Lease tokens (#1625). A `cache_put_if` with `lease_token: true` that applies
  returns a short-lived broker token granting what the caller's lease templates
  (RBAC objects such as `stream:t1/prod/wl.{leases}.out`) name for the key, so
  nodes sharing an identity can write a workload's output only while they hold
  its lease. The key's owner mints it with a key every broker shares
  (`FELIX_LEASE_TOKEN_KEY_FILE`), with no control-plane call on the claim, and
  a lease token's open streams end at its `exp`. Negotiated as
  `FEATURE_LEASE_TOKEN`; forwarded as the new peer kinds 45 and 46. Rust client
  only: `cache_put_if_lease` on `Connection` and `Client`.
- A refused start offset now tells every client where to resume (#1684). The
  cursor error in the C ABI (`felix_last_cursor_error`), C#
  (`FelixException.Cursor`), Python (`CursorError`) and TypeScript
  (`CursorError`) carries the reason, the requested and nearest available
  offsets, and the head trim's headers, as the Rust client's already did.
- `felix-broker inspect records --json` reports `headers_bytes`, the size of a
  record's key and headers block (#1688).
- The Kafka listener can keep record keys and headers (#1688). With
  `FELIX_KAFKA_RECORD_HEADERS=true`, a produced record's key and headers are
  stored with it when the broker also accepts record headers (a broker outside
  a cluster, unless `FELIX_RECORD_HEADERS=false`; a cluster once its fleet
  finalizes `record_headers`), and a fetch returns them, including those a
  Felix client published. The variable is off by default, because the first
  stored block moves the logs to storage format v8, which an older build
  refuses to open: enabling the Kafka listener alone never does that. Off, keys
  and headers are dropped and counted in `felix_kafka_produce_dropped_total`
  as before. A null header value is stored as an empty value, and a header name
  starting with `felix.` or an empty one is refused as `INVALID_RECORD` (the
  message reaches Produce v8 and later clients). Header bytes count toward the
  tenant's publish quota. Producer timestamps are still dropped. A record with
  no key or headers is fetched byte for byte as before.
- A single broker now accepts and delivers record headers (#1688). A client that
  offers `EXT_RECORD_HEADERS` in `Auth` is answered with it and can publish a
  key and headers with each record; a subscriber that offers it gets them back
  on live delivery, replay and after a restart. A durable stream stores them in
  storage format v8, so a log moves onto v8 only for the first record that has
  headers. Header names starting with `felix.` are reserved and refused. Every
  other client gets the same bytes as before. A clustered broker accepts them
  once its fleet finalizes `record_headers`, and a data directory that stored
  one refuses to join a fleet that has not. Consumer groups do not deliver
  headers. A retried idempotent batch is matched on its payloads only, so a
  re-send with changed headers is not stored with the new ones.
  `FELIX_RECORD_HEADERS=false` makes a single broker refuse every publish that
  carries headers, which keeps its logs at v7 and readable by older builds;
  turning it off later leaves stored headers readable. See `docs/protocol.md`.
- The Rust client publishes and reads record headers (#1688). `Client::publish_with_headers` and `publish_batch_with_headers` (and the same on `Publisher`) send each record with a `RecordHeaders` key and headers, and `Event::headers` returns them on read. The client offers the extension in every `Auth` unless `ClientConfig::record_headers` is turned off, in which case the `Auth` is the one it sent before. A publish with headers against a broker that did not accept them fails with `RecordHeadersError::Unsupported` and sends nothing, and a header name that is empty or starts with `felix.` is refused before sending. Records with no key and no headers go out as the plain frame. `Event` gained a field, so code that builds or destructures one by name needs `headers`.
- Replication and forwarding carry record headers (#1688). A leader ships each
  record's key and headers with it to a follower that offers the new
  `RECORD_HEADERS` peer capability, so the follower's log holds the same
  records, a promoted replica delivers the same headers, and the promotion
  catch-up fetch brings them back too. The batch checksum covers them. A forward
  carries them to a shard owner that offers the capability. A follower from an
  older build is held at the first record with headers instead of being sent it
  bare (`headers_unsupported` in `felix_broker_replication_shipped_total`). A
  cluster accepts record headers once its fleet finalizes `record_headers`,
  which a new cluster does at its first registration. New peer message kinds 49
  to 51; a batch without headers is byte for byte what it was. See
  `docs/internal-protocol.md` and `docs/replication-design.md`.
- A broker writes a `record-headers` marker in its data directory before it
  first stores a record with headers, and refuses to join a fleet that has not
  finalized `record_headers` while the marker is there. A data directory written
  by a main or nightly build before this change can hold headers without the
  marker: do not add it to a fleet that has not finalized `record_headers`.
- Storage format v8: a record may carry a key and headers (#1688). Bit 26 of
  the record's length word marks a length-prefixed block at the front of the
  body, which storage keeps as given. A log moves onto a v8 segment only for
  the first record with one, and from then on older builds refuse it. Records without a key or headers are byte for byte
  what v7 wrote, pinned by golden vectors.
- The wire format can carry a key and headers with each record (#1688). A new
  frame flag, `FLAG_EXTENDED`, opens a `u32` extension word, and its first bit
  puts a length-prefixed headers block before every record of a publish batch or
  event batch. `Auth` and `AuthOk` gain `client_flags_ext` and `server_flags_ext`
  to negotiate it, and `felix-wire` gains `RecordHeaders` to build and check the
  block. No broker or client sends it yet, so every frame on the wire is
  unchanged. See `docs/protocol.md`.
- A broker can accept MQTT 3.1.1 and 5.0 connections: set `FELIX_MQTT_LISTEN`
  (#1689). The listener runs on its own tokio runtime, caps connections per
  broker and per source address, paces new ones, and authenticates `CONNECT`
  with the tenant id and a Felix token. It answers pings and enforces keepalive,
  and ends a connection when its token expires or is revoked. Every `PUBLISH`
  and `SUBSCRIBE` is refused until the publish and subscribe paths land. With
  the variable unset the broker is unchanged. See `docs/mqtt-compatibility.md`.
- A durable stream can be mounted at an MQTT topic prefix (#1690): create it
  with `"mount": "plant/"`, or set, change or clear the mount with a `PATCH`
  (`null` clears it). A tenant's mounts may not overlap, in any namespace; the
  control plane refuses an overlap with `409` inside the write, in every store,
  so racing requests cannot both succeed, and refuses a mount on a stream that
  is not durable with `400` on create and `409` on a `PATCH`. Postgres migration 0041 adds `streams.mount`, and
  under Raft a mount needs metadata level 24 on every member. Brokers receive
  the mount with the stream and resolve each MQTT `PUBLISH` topic to its stream
  and shard by longest prefix. A publish to a topic under no mount closes a
  3.1.1 connection and gets reason 0x90 under 5.0, counted in
  `felix_mqtt_refused_total{reason="unmounted"}`; a publish to a mounted topic
  is still refused until the publish path lands. Streams with no mount are
  unchanged. See `docs/mqtt-compatibility.md`.
- The MQTT listener forwards a publish for a shard another broker owns to that broker, so a device can publish through any broker in a cluster (#1691). The forward carries the connection's producer id and batch sequence in a new internal kind, `SequencedForwardPublish` (52), offered as the `SEQUENCED_FORWARDS` capability (`1 << 18`). If the forward's answer is lost, for example because the owner died, the batch is sent again under the same sequence to whichever broker owns the shard next, and a log that already holds it answers with its offsets instead of writing it twice. An owner that predates the kind is never sent it; the message is refused `not_owner` as before. A connection without credentials still publishes only to shards its own broker owns, and a token the owner refuses is answered `not_authorized` (`PUBACK` 0x87). A new unknown-outcome reason, `forward_unanswered`, closes the connection when no owner answered within the forward budget.
- The MQTT listener publishes at QoS 0 and 1 to a mounted durable stream whose shard the broker owns (#1691). A `PUBACK` is sent only after the write has the acknowledgement the stream's consistency asks for, in the order the publishes arrived, and a write whose outcome is unknown closes the connection instead of answering. Each connection publishes under its own producer id, batches publishes read while a write is out, and is held to `FELIX_MQTT_MAX_INFLIGHT` (default 64), advertised as `Receive Maximum`. The topic is the record's key and the MQTT fields are `felix.mqtt.*` headers, so the first MQTT publish to a mounted stream moves its logs to storage format v8. A shard owned by another broker is refused, since forwarding comes later; QoS 2 and retained publishes are refused. Counted in `felix_mqtt_published_total` and `felix_mqtt_refused_total{reason}`. With `FELIX_MQTT_ANONYMOUS_TENANT` set, a connection without credentials can now publish to every stream mounted for that tenant.
- MQTT over WebSockets for browser clients (#1700): set `FELIX_MQTT_WS_LISTEN`
  next to `FELIX_MQTT_LISTEN` and the broker serves `ws` or `wss` (following
  `FELIX_MQTT_TLS`) on a second socket. It shares the MQTT listener's runtime,
  limits, connection caps and authentication. The upgrade has a header size
  limit (`FELIX_MQTT_WS_MAX_HEADER_BYTES`), a time limit
  (`FELIX_MQTT_WS_UPGRADE_TIMEOUT_MS`) and an `Origin` allow-list
  (`FELIX_MQTT_WS_ALLOWED_ORIGINS`; a browser is refused until it is set).
  With the variable unset the broker is unchanged. See
  `docs/mqtt-compatibility.md`.
- The control plane re-admits a copy whose storage was replaced and keeps placement off it until then (#1737). Under `joint_fence` a replaced member is a learner: no failover picks it and no majority of a move counts it. When the leader's report shows it caught up under its new storage id, placement writes the same set again at the next generation, naming that id and listing the member in the assignment's `learners`. It counts again once the leader's report at that generation lists it in the new `holds_start` field, the followers holding the generation's start record. Both fields are metadata level 23 under Raft, Postgres migration 0040, and finalizing `joint_fence` needs that level, `generation_start` finalized first, and every serving broker reporting `start_holders`, which brokers now add to their reported features. A leader reports `holds_start`, and a joint fence treats a member kept under another storage id as a set change even with the same node list.
- A cluster test that catches shard starvation (#1760). A lease canary renews keys in a small
  `Quorum` cache while hundreds of replicated shards are created and appended to, and fails if
  a lease lapses, a renewal takes longer than its bound (4 s per PR, 2 s nightly), or a read
  takes over 2 s. Pull requests run it at 600 streams; `scale-nightly.yml` runs it at 1500
  every night and opens an issue labelled `scale-nightly` on failure. See
  `docs/cluster-harness.md` ("Shard starvation").
- Under `replica_election`, a follower can stand for one shard whose leader's broker is alive but makes no progress on it, so such a shard recovers with the control plane down (#1914). It stands only when its copy holds a generation that never started and it has had no batch or fence from the leader for `FELIX_SHARD_SUSPECT_AFTER_MS` (120 s by default, `0` turns it off). Idle shards are never suspected, and a control plane that renames the shard first restarts the clock. A standing now gets its 3 s to open from when its route is published, not from its ballot, so a slow routing feed no longer makes each election burn several generations.

  An elected leader whose generation the control plane also gave to another broker, before going down, fences its set again one generation up once that has lasted `FELIX_SHARD_SUSPECT_AFTER_MS` with a copy refusing it, so the refused copy rejoins instead of staying out until the control plane is back.

  A leader elected with the control plane down that then restarts stands for its shard again after `FELIX_SHARD_SUSPECT_AFTER_MS`, instead of staying refused for its own ballot until the control plane is back.
- The control plane names a `Quorum` shard's leader again one generation up, on the same set, when the leader's broker is live but the leader has shown no progress at its generation for `FELIX_SHARD_STUCK_LEADER_MS` (70 s by default, never under two report TTLs; `0` turns it off) (#1914). Progress is a first report at the generation, a report with nothing waiting on a majority, or a majority's position moving, so idle and slow shards are left alone. A shard stuck behind a fence that never settles, a failed open or a halt that lasts until its assignment changes no longer stays stuck. Never during a move, a fence, a set change or an election, nor without a live majority; when more than 64 leaders (or an eighth of those watched) look stuck at once, a pass renames one of them, the first that can be renamed. A leader that never opened gets twice the bound. Renames back off and stop at four per shard an hour per control-plane instance, sixteen per pass. Each logs a warning and counts in `felix_shard_move_steps_total{step="stuck"}`.
- The Python, TypeScript, C# and C clients can present a client certificate to a broker started with `FELIX_TLS_CLIENT_CA`, as the Rust client already could. Python takes `client_cert_file` and `client_key_file`, TypeScript `clientCertFile` and `clientKeyFile`, C# `ClientCertFile` and `ClientKeyFile`, and C the same two names as `client_cert_file` and `client_key_file` in `FelixConnectOptions`. Give both PEM files or neither; a missing file, a bad PEM, or one file without the other is an invalid argument naming the problem. `FelixConnectOptions` grew two pointer fields after `reconnect_max_backoff_ms`, and a caller built against the older header presents no certificate.
- A broker can be published to in-process, without a connection (`felix_broker_service::serving::direct_publish`): it resolves a target and runs the same fence, append and quorum wait as a QUIC publish, and tells a refusal that wrote nothing from an outcome that is unknown. The publish worker shares that final step (#419).
- Python client: matches the Rust client for record headers (`publish(headers=)`, `publish_batch(headers=)`, `Event.headers`, `RecordHeaders`), `publisher` and `timestamp_micros` on events and group records (`publishers=`, `timestamps=`, `record_headers=` on the client), `cache_put_if_lease` with `LeaseToken`, producer `hand_off_batch`, `hand_off_batches` and `hand_off_abandon` returning `Handed`, subscription `moves`, `reconnects`, `stream_deleted` and `queue_capacity`, the broker inspection calls (`inspect_shard`, `list_subscriptions`, `topology`, `shard_owners`, `stream_routing`, `cache_shards`, `supports`) and `ClientTuning` for transport and queue settings. Only `publish_json` and a custom `quinn` transport stay Rust-only.
- C and C# clients reach parity with the Rust client for record headers,
  lease-token writes, per-principal identities, page reads, topology refresh and the
  subscription live offset. C: `felix_client_publish_with_headers`,
  `felix_client_publish_batch_with_headers` (`FelixRecord`, `FelixHeader`),
  `felix_event_key` / `felix_event_header_count` / `felix_event_header`,
  `felix_client_cache_put_if_lease`, `felix_client_with_identity`, `felix_client_with_identity_provider`, `felix_client_read`,
  `felix_client_refresh_topology`, `felix_client_connections_per_node` and
  `felix_subscription_live_offset`. `FelixConnectOptions` gains
  `disable_record_headers`, so record headers are offered unless it is set. C#:
  `PublishWithHeadersAsync`, `PublishBatchWithHeadersAsync`, `FelixEvent.Key` and
  `Headers`, `PutIfAbsentLeaseAsync` / `PutIfVersionLeaseAsync`, `WithIdentityAsync` (a fixed token or a provider),
  `ReadRangeAsync`, `RefreshTopologyAsync`, `GetConnectionsPerNodeAsync` and
  `FelixSubscription.LiveOffset`. A refused record header maps to
  `FELIX_STATUS_INVALID_ARGUMENT` and an unsupported broker to
  `FELIX_STATUS_UNSUPPORTED`. A batch of headered records must hold at least one record in both clients. The client fixture now finalizes `record_headers` and brokers mint lease tokens (cache `leases`).
- C and C# clients reach parity with the Rust client for inspection, subscription counters,
  queue and transport options, and producer hand-offs. C: `felix_client_supports`,
  `felix_client_inspect_shard`, `felix_client_list_subscriptions`
  (`FelixSubscriptionFilter`), `felix_client_topology`, `felix_client_stream_routing`,
  `felix_client_shard_owners` and `felix_client_cache_shards`, which answer structured data as
  one JSON string with the wire's field names;
  `felix_subscription_moves`, `felix_subscription_reconnects`,
  `felix_subscription_stream_deleted` and `felix_subscription_queue_capacity`;
  `felix_producer_hand_off_batch`, `felix_producer_hand_off_batches`,
  `felix_producer_hand_off_abandon` and the `FelixHanded` handle
  (`felix_handed_offset`, `felix_handed_done`, `felix_handed_free`); and new
  `FelixConnectOptions` fields at the end of the struct for the subscription queue policy and
  capacities, publish and cache pool sizes, QUIC windows, `max_frame_bytes`, `ack_on_commit`
  and the connect and finish timeouts. C#: `GetSupportsAsync`, `InspectShardAsync`,
  `ListSubscriptionsAsync`, `GetTopologyAsync`, `GetStreamRoutingAsync`,
  `GetShardOwnersAsync` and `GetCacheShardsAsync` with typed records,
  `FelixSubscription.Moves` / `Reconnects` / `StreamDeleted` / `QueueCapacity`,
  `FelixProducer.HandOffBatchAsync` / `HandOffBatchesAsync` / `HandOffAbandonAsync` returning a
  `Handed`, and the same options as properties of `FelixClientOptions`. The client fixture
  file gains `inspector_token`.
- The TypeScript client now covers what the Rust client does. `publishWithHeaders` and `publishBatchWithHeaders` send record keys and headers, and `Event.headers` reads them back. `Event`, `GroupRecord` and `ShardedGroupRecord` carry `publisher` and `timestampMicros`. `cachePutIfLease` returns a `LeaseWrite` with a token for `withIdentity`. A subscription reports `moves`, `reconnects`, `streamDeleted` and `queueCapacity`. `Client` gains `supports`, `inspectShard`, `listSubscriptions`, `topology`, `streamRouting`, `shardOwners` and `cacheShards`. `Producer` gains `handOffBatch`, `handOffBatches` and `handOffAbandon`, which return a `Handed`. `connect` takes the transport, queue and timeout options of `ClientConfig`, and refuses a value that cannot be right before connecting. A refused header name is an `InvalidArgumentError`.
- A promoted leader offers `UNIFIED_FENCE` and counts each attested fence answer by what it attests: a promise only from a copy that kept its ballots, and coverage only from a copy that holds every record it acknowledged. The fence opens on a majority of promises in every set it must fence, with trusted answers meeting every majority of each, or on promises alone for a leader continuing its own generation. Its own copy counts by its own attestation. Answers from older brokers count as before. `FELIX_UNIFIED_FENCE=0` turns it off; a memory-only broker counts as before.
- Under the unified fence, a copy on a data directory that once lost its ballots (a wipe or a restore) counts again once a set written after the loss readmits it, and the readmission survives restarts (a `readmitted` line in `copy-trust`). A fence also trusts an answer the control plane's `readmitted` record vouches for. A report from a leader that elected itself records no such entry.
- The control plane records when the leader of a set that re-admitted a replaced copy reports it caught up (`readmitted` on the shard assignment, metadata level 30, Postgres migration 0046). This is the durable evidence a fence will trust such a copy on after a restart. Below level 30 nothing is recorded.
- A replica answers a fence from a caller that offered `UNIFIED_FENCE` where it would refuse a learner or the copy it led before a crash, and its attestation says the answer counts for no promise or covers nothing. A caller that did not offer the capability gets the answer it always did.
- The broker-internal protocol has a fence answer that carries the replica's account of its copy (`FenceAttestedOk`, kind 54): the set generation its promises count from and whether it holds every record its seat acknowledged. It is negotiated with a new `UNIFIED_FENCE` capability, so peers that do not offer it still exchange the same frames.

### Changed
- The simulator, `felix-sim`, now runs whole clusters deterministically: a seed replays event for event, brokers keep their data in memory, peers talk over a simulated network, each broker and the control plane get their own clocks, and the nemesis can cut power, crash uncleanly and act as a placement operator (#419, #2037, #2038, #2039, #2041). Its seed batch runs in its own non-blocking CI job. It is test tooling and changes nothing a broker does.
- Brokers now keep a wiped copy from voting under `joint_fence` whenever the fleet has it, with no switch left in the build, and report it as `non_voting`. The control plane no longer refuses `joint_fence` outright: it finalizes it once every serving broker reports `peer_election`, `start_holders` and `non_voting`, so a fleet mixing builds stays safe whatever order they were upgraded in. It also needs `stream_incarnations` and `cache_incarnations` finalized first: under joint fences a broker opens a new stream's or cache's shard only once its incarnation, above 0, says nothing came before it (#1862). A broker that reports `joint_fence` cannot know whether the fleet has it until its registration is answered, so it treats that window as if the fleet might: until the answer arrives, a copy whose set names another storage id for it answers with a retryable refusal, and a follower takes a fence or records at a new generation only on a fresh control-plane read. A broker that does not report it, which is every release build today, behaves as before. The cluster harness turns joint fences on with `ClusterConfig::joint_fence`, and a new cluster test follows a wiped follower from learner to counted voter across a failover.
- A shard stalled during a failover no longer holds up the other shards on its publish stream. A pipelining client can offer `FEATURE_PUBLISH_ANSWER_ON_COMPLETION`, and a broker that grants it a window answers plain acked publishes as they complete instead of in request order. Idempotent publishes keep request order among themselves, so a producer still sees batch n fail before any `sequence_gap` for batch n+1, and every publish still holds its window slot until it is answered. The Rust client offers the bit and keeps writing to a stream while answers are outstanding. Older clients and brokers exchange the same frames as before (#1417, #1920).
- `felix_authz::PermissionMatcher` skips any permission whose object holds a
  `{` or `}`, and `FelixClaims` has an optional `lease` claim. The control
  plane checks such objects as lease templates when a policy is written, and
  refuses malformed ones.
- A policy object that holds `{` or `}` is now a lease template. An existing
  grant on a literal cache key containing braces, such as
  `cache:t1/prod/c/{leases}`, stops granting that key and instead lets the
  holder of key `K` of cache `t1/prod/leases` get a lease token for `c/K`.
- `Broker::publish_records_idempotent` takes a new `headers` argument, each
  record's key and headers block (#1688). Pass `None` for the previous
  behaviour. `felix_kafka::Settings` gained `record_headers`, and
  `KafkaListenerConfig` the same field.
- The wire types changed in ways that break code building or matching them
  (#1688). `PublishBatch`, `AckedPublishBatch`'s batch, `EventBatch` and
  `SharedEventBatch` gain a `record_headers` field, `EventBatchMeta` gains
  `record_headers`, and `Message::Auth` and `Message::AuthOk` gain
  `client_flags_ext` and `server_flags_ext`, so struct literals and exhaustive
  patterns need the new fields. `Error` gains `UnknownExtension` and
  `InvalidRecordHeaders`. `has_unknown_flags` and `Frame::decode` now accept
  `0x8000` (`FLAG_EXTENDED`); with all sixteen flag bits defined, no frame is
  refused for its flags alone, and the body decoders refuse the bit where it has
  no meaning. The broker still refuses it.
- A `Connection` opens its pooled connections only as its traffic needs them (#1779). The publish pool still opens at connect; the event pool opens one connection per subscription up to `event_conn_pool`, and the cache pool opens on the first cache request. A subscriber with the default settings holds 5 broker connections instead of 20, so about 100 of them fit under the broker's default per-address cap (`FELIX_MAX_CONNECTIONS_PER_IP=512`) instead of about 25. Pool sizes are now ceilings, and a client using every kind of traffic holds what it did before.
- The cluster test harness keeps a restarted broker's previous log (`broker.log.previous`) with the kept logs, and the failover canary uploads every broker log gzipped with replication at debug (#1914).
- Opening a log now syncs its directory once instead of up to three times (first segment, durable mark, then again after the mark), which cuts the directory fsyncs a bulk shard create makes. The guarantee is unchanged: every entry of a new log is durable before the open returns.
- Every call a broker makes to the control plane for registration, heartbeats, the assignment watch, the node catalog and replica reports now goes through the `ControlPlaneLink` trait in `felix-replication`, with `HttpControlPlaneLink` as the HTTP implementation. Behaviour on the wire is unchanged. `ReportTo` carries a `link` in place of `client` and `base_url`, and the membership, watch and catalog functions take a link in place of a client and base URL (#419).
- `felixctl` is the one operator command line, and `felix-controlplane admin` is gone. No alias is left. What replaced what: `admin moves` is `felixctl shard moves`; `admin plan` is `felixctl placement plan`; `admin replication` is `felixctl placement replication`; `admin move SHARD NODE` is `felixctl shard move NAME N --to NODE`; `admin cancel` is `felixctl shard move cancel NAME N`; `admin abandon` is `felixctl placement abandon NAME N --yes`; `admin pause` and `admin resume` are `felixctl placement pause` and `resume`; `admin backup-point` is `felixctl backup-point`; `admin features` is `felixctl features ls`; `admin features finalize` is `felixctl features finalize`, which now asks before the one-way change (`--yes` off a terminal). Shards are named by the context's tenant and namespace instead of a `tenant/namespace/name/shard` path, and the connection comes from a context, `FELIX_CONTROLPLANE_URL`, `FELIX_CONTROLPLANE_TOKEN` and `FELIX_CONTROLPLANE_CA` instead of `--url`, `--token` and `FELIX_TOKEN`.
- `felixctl data inspect`, `felixctl data restore-point` and `felixctl controlplane migrate` run `felix-broker inspect`, `felix-broker restore-point` and `felix-controlplane migrate` and exit with their status. They find the program with `--broker-bin` or `--controlplane-bin`, then `FELIX_BROKER_BIN` or `FELIX_CONTROLPLANE_BIN`, then `PATH`. The server programs keep these subcommands.

### Fixed
- An elected leader that restarts before the control plane adopts it now rebuilds its standing from its own log (its ballot, and the record that it opened at the elected generation), fences at that generation again and reports, instead of forgetting it. A shard whose generation was claimed twice keeps serving instead of waiting for the control plane to write it again. A standing a majority has moved past is withdrawn within 3 s (#1196).
- Starting without the control plane (`FELIX_START_WITHOUT_CONTROLPLANE`): a clean stop before registering no longer deletes a view an earlier start wrote when the deregistration never reached the control plane. A directory once marked `replaced-storage` can start from its view again once it has registered under its current id: the marker now records that id and the control plane's incarnation (markers from older releases still refuse). A restore check the control plane refuses with a 401 or an unreadable answer logs a warning instead of debug. A shard ended for silence serves readers again when reopened at the same generation. Tenants and namespaces created from the view are unregistered when the first snapshots lack them. The view writer skips the rebuild on a second in which nothing it reads changed, and the panic log flush no longer blocks on a full queue.
- The control plane's Raft store now commits on tokio's blocking pool instead
  of an async worker (#1705). Each commit fsyncs, and under disk load a slow
  flush stalled the other tasks on that worker. On a one-worker runtime, such
  as a control plane limited to one CPU, that was enough to start an
  election. Write order and durability are unchanged.
- When the control plane records an election without adopting it, the leader it still names now reports that it cannot serve the elected generation (`refused` in the replica report: the generation and the node it was promised to). It sends it when its open is refused because it promised the generation away, and when a majority of the set answers its fence with a promise to another node. Placement then names it again at the next generation on the same set (`election_refused`). Before, writes to the shard waited for the pending-set timeout or a lease lapse, or for good with no pending set. Placement acts only on that report, at exactly the assignment's generation. It skips the step while a move has a successor named or the leader is draining, and takes it during a follower replacement, keeping the joining copy. Under Raft the field needs metadata level 25; under Postgres it is migration 0042 (#1730).
- A control-plane member could fail to restart after a snapshot it built
  finished after a newer snapshot it received from the leader (#1745). The
  older snapshot replaced the newer one on disk while the log was already
  purged up to the newer one, so replay asked for entries that were gone. A
  snapshot is now written only if it is newer than the stored one, checked in
  the same transaction as the write.
- A leader no longer counts a learner's acknowledgements toward its commit or counter marks (#1762). A copy re-admitted after a wipe answers batches with the new internal kind `ReplicateLearnerOk` (47) until it is a voter again, and the leader leaves it out of every majority while still counting it in the set's size. The kind goes only to a caller that offered the new `LEARNER_ACKS` capability; any other caller gets `ReplicateOk` as before. Without this, once elections run, a leader could acknowledge a write on a copy whose pre-wipe promise let a candidate open without it.
- Creating many single-shard streams at once no longer makes the control
  plane move existing shard leaders (#1766). A new shard's leader now goes to
  a broker under the cluster's floor share before one under its ceiling, so
  such a batch leaves the leader totals within one of even. Before, a batch
  could leave them two apart, and the balancer evened them by moving the first
  shard in key order, often the same cache each time, holding its writes while
  it was fenced.
- Evening out leader totals moves a stream shard instead of a cache shard
  (#1768). Placement used to move the first over-share shard by name, often
  a cache, so a delete or a drain that left the totals two apart moved a
  cache and fenced it for every client using it. Caches are now planned
  after the streams, so a stream shard goes first whenever one can.
- A broker that opens again, fenced, at a generation it already started now writes a new generation-start record, and its report of a set change's joint start counts from that record rather than the generation's first. Records an earlier stint at the generation acknowledged on the old set alone are then on a majority of the new set before the control plane flips to it. Once elections ship this covers a broker elected at a generation and then named there by a cut-over. Today it adds one record when a replicated leader restarts, which a subscriber that did not negotiate `skipped_before` reads as one more false drop (#1787).
- A copy with no promise no longer waits on the control plane while it
  answers a peer request (#1791). Its confirmed assignment read held the peer
  lane for a control-plane round trip, so during a bulk create every new
  shard's first fence stood in front of other shards' fences, batches and
  lease renewals. A new shard's copy now skips the read when its routing
  view holds the creation of the shard's incarnation naming its storage id. Any other copy
  with no promise reads in the background, one read per shard at a time,
  refuses retryably until an answer arrives, and keeps the answer fresh
  while the leader keeps asking, for up to twice the control-plane sync
  interval after a refusal. A move's destination or a newly added follower
  starts the read as soon as its assignments name it, so the leader's first
  request is usually answered.
- A control-plane outage no longer refuses `Auth`s or forwarded writes for tenants a broker already holds keys for (#1793). Brokers renew each tenant's JWKS in the background about every 10 minutes and keep verifying with the cached keys while a renewal fails, for up to 24 hours after the last successful fetch. Before, the keys expired an hour after a fetch and the next request fetched them inline, so an outage at that moment refused every token of the tenant.
- A token signed by a key the broker has not seen makes it fetch the tenant's JWKS once (shared by concurrent requests, at most every 10 seconds per tenant and within a small broker-wide budget) and verify again, so a newly staged signing key works without waiting for a cache to expire. A retired key stops verifying within about 10 minutes instead of an hour. New metrics: `felix_jwks_renew_errors_total` and `felix_jwks_oldest_age_seconds`.
- A leader no longer starves shards when more than 16 have work (#1794). Under
  a steady stream of appends the same 16 shards kept the replication pass
  slots, and a shard with one write could wait until its `Quorum` publish timed
  out with both followers idle. Shards now take turns: a finished pass goes
  behind the shards already waiting, shards with new writes or a write waiting
  on the mark go first, and fences have their own 16 slots. An append now wakes
  a pass for its own shard only, instead of every shard the broker leads, which
  also cuts the driver's work on a broker leading many idle shards. Only the
  first append to a shard since the driver last looked wakes it, so a busy
  shard's publishes no longer contend on one shared wake-up per append. New
  metrics show the queue (#1797): `felix_broker_replication_scans_total{wake}`,
  `felix_broker_replication_passes_waiting` and
  `felix_broker_replication_slot_wait_seconds{queue}`.
- A broker answers fences, tail fetches, pre-votes and pings on a peer
  connection's control stream as each one finishes, instead of one at a time
  (#1796). During a burst of shard creates, the fences that confirm cache reads
  and the pings followers send their leaders no longer queue behind the new
  shards' promotion fences, where a long enough queue read as a dead leader.
  Answers are matched by correlation id, so older peers need no change. A
  follower still runs one leader's promotion fences one at a time, so a burst
  of them does not slow the publishes it is already replicating.
- A cut-over's joint fence takes the set being left from the control plane's pending change on the route, not from the broker's watch or log, which could disagree after an election the control plane recorded without taking (#1806). A failover fences a majority of both the control plane's set and the set the promoted broker's log keeps when they differ, in members, voters or copies, counting each only from the copies it names. Dormant behind the `joint_fence` fleet feature.
- A fenced shard move whose destination broker goes down (or starts draining) no longer holds the shard's writes until the two-minute fence timeout. The pass after the broker is marked down gives the move up and the old leader serves again at a new generation, as an operator's cancel does (#1808).
- Placement no longer moves shards for balance while a broker is down or a restore is copying a shard back. Fencing a cache or stream then could refuse its writes for minutes while the remaining brokers took over the dead one's shards. A balance move already staged is dropped before it fences, freeing its move slot. Failover, restores, drains and an operator's moves are not held, and a broker that never returns holds balancing for at most `FELIX_SHARD_RESTORE_AFTER_MS` (five minutes when that is `0`) (#1808).
- Under `joint_fence`, a `Quorum` cache's counter updates now wait for a majority of both the old and the new
  replica set while a set change is pending, and the leader reports the change's start only once the counter
  log's start record is on both majorities too. Before, a counter update acknowledged before the cut-over could
  be held by only the leader of the new set once the control plane took it (#1830).
- A subscriber that follows a shard move no longer skips a record that was waiting
  for the committed mark when the move came (#1835). A generation-start record
  written behind the held record moved the `shard_moved` resume position past it,
  though the record stayed on disk and the next leader committed it.
- A subscriber of a leader that lost its shard could be told to resume past
  records it was never offered (#1837). When the old leader's log took the
  new leader's records, or was rebuilt at its request, before its readers
  were ended, the move's `resume_from` named a position past them, and a
  batch it had held for the commit mark was skipped too. Readers are now
  ended as soon as that happens, at the position they had reached.
- A replica the node catalog does not name no longer shrinks its shard's
  majority (#1845). A broker builds routes before its first `/v1/nodes` read
  succeeds, and such a replica used to be dropped from the route. With an empty
  catalog a promoted leader of three opened without fencing either follower,
  and a `Quorum` write was acknowledged on the leader alone. The replica now
  stays in the route without an address and counts as one that has not
  answered, so the shard waits for a real majority.
- A leader that lost a `Quorum` stream to a move no longer answers reads for it as if it still served it (#1852). After a move to a route with no replicas it could deliver records to live subscribers before a majority had them, and history reads, Kafka `Fetch` and consumer-group polls could return them too. A Kafka `ListOffsets` for `latest`, or a group seek to `latest`, that raced the move could answer the start of the log, rewinding the consumer. The read bound now checks that this broker serves the shard before anything else. Where it does not, group operations are refused as fenced and Kafka answers `NOT_LEADER_OR_FOLLOWER`. A broker that serves a shard with no replicas still reads it in full. A broker that has just taken a `Quorum` shard over has no mark at its generation yet; it used to answer `latest` with the start of the log there too. Now Kafka `ListOffsets` for `latest` answers `OFFSET_NOT_AVAILABLE` (v5 and later) or `LEADER_NOT_AVAILABLE` (earlier versions), both retriable, while earliest and timestamp queries are still answered; `Fetch` answers empty; and group polls, seeks and describes are refused as `shard_unavailable` (`not_ready`) until the first mark.
- Under `joint_fence`, a leader no longer waits forever when it cannot know the replica set its generation replaced, in the two cases where it has evidence that no earlier set holds acknowledged records. A leader restarted after the finalize at a generation it opened before it keeps that generation's set and its own ballot: it now reports the generation refused with no node named, and placement names it again one generation up on the same set (step `set_unknown`, broker counter `felix_broker_fence_set_unknown_total`). A new shard whose first assignment reaches its leader in a control-plane snapshot opens at once: snapshot items now carry `first_assignment` for a shard's first assignment, as the `assigned` change does. A leader whose log keeps no set and has no such mark, or keeps the set under another node's ballot, still waits, since a rename could lose records the old set acknowledged. Under Raft, finalizing `joint_fence` now needs metadata level 25, where the refusal report is kept (#1872).
- Under `joint_fence`, a failover now also fences the set an earlier joint fence was leaving when that fence may never have opened (#1878). That is the case when the failing-over broker's log keeps the old set beside its own and holds no record written at its own set's generation. Before, the failover fenced only the control plane's set before the route and the log's own set. After a set change whose fence never opened, it could open on majorities that held no copy of a write acknowledged before the change. No release can finalize `joint_fence` yet.
- Under `joint_fence`, a replica now keeps every replica set since the last generation it knows opened, and a failover fences all of them (#1881). Before, a replica kept one set being left, so two fences in a row that never opened (lease churn is enough, no set change needed) overwrote the older set, and a later failover could open without a write only that set held. A kept set is dropped only once the log durably holds a record of a newer generation. At most 16 older sets are kept; past that a replica refuses a fence that would add one but still takes a fence on a set it keeps. Fences carry the older sets in a new kind, `ElectionKeptFence`, sent only to peers offering the `KEPT_SETS` capability, and the `replica-set` file gains an optional section an older build refuses, written only once `joint_fence` is finalized. No release can finalize `joint_fence` yet.
- A replicated shard no longer holds a new record back from its healthy
  followers while it waits on a dead one (#1886). A pass with no majority yet
  waited on every follower it had shipped to, and only gave up early when some
  follower was busy with an earlier pass. A level follower that had been sent
  nothing could not make the majority, so a `Quorum` publish waited out the
  dead peer's request. Now a record appended to the shard ends that wait once
  a follower that counts has answered without vouching for anything (it was
  sent nothing, or it refused).
- A wiped copy that finished catching up after its replication pass had moved on is now reported holding its generation's start, so the control plane re-admits it even when nothing more is written to the shard (#1892).
- A replicated shard whose majority needs two slow followers no longer stops
  acknowledging writes (#1895). The leader counted a follower toward the
  quorum mark only if it answered in the current replication pass, and two
  followers that kept answering in different passes were never counted
  together. An answer now keeps counting after its pass, for what it said the
  follower holds, until the leader sees that follower's copy change: a new
  storage identity or incarnation, a request to it that fails, or an exchange
  that has not yet found the same copy again.
- A leader now reports its generation refused when a follower took a newer generation after the leader opened and no majority is left without that follower (#1914). Before, the follower refused every batch, the shard's writes timed out, and the control plane was never told, so it never named a new generation. A follower whose routing view is ahead because it took a candidate's fence now also counts as having a newer generation, both during a fence and after the leader opens. Two ways this state arose are prevented too: a follower no longer stands against a newer leader whose fence it took unless it suspects that leader, and a leader that won an election refuses pre-votes while it fences and once it has opened.
- Elections settle while the control plane is paused or hung, not only when it is down (#1914, #1009). A broker now reads the node catalog in the background and publishes its routes without waiting for it, so a control plane that takes requests and never answers no longer holds every elected leader's route past the candidate's 3 s open deadline. A broker that restarted and is waiting for the control plane to seed it refuses peer pings, so the followers of the shards it led elect around it instead of waiting for the control plane. A control plane that resumes after a pause no longer marks live brokers down for the heartbeats it did not read during the pause.
- A leader named below its own ballot now reports the generation refused instead of retrying its fence forever (#1914). With election on, a standing withdrawn before it fenced any replica leaves the ballot only in the candidate's own log. When the control plane then named that broker at a lower generation, its replicas took the fence but the broker could not keep its own ballot, so the shard never served, even after the killed broker came back. The same holds when its own log promised the generation to another node.
- Two survivors of a lost leader no longer split an election at one generation because the first candidate's fence is slow to arrive (#1914). The follower second in the order now asks its voters again after its wait and does not stand if one that said yes now refuses, so it sees the first candidate's ballot instead of standing against it. Each split cost a generation on both candidates. Candidates that cannot hear each other can still split; the random backoff separates them.
- More shards that a live leader could not serve now get reported to the control plane, or recover on their own, instead of staying down (#1914). A follower that took a newly elected leader's fence stands again once that leader says it is no longer standing, or after `FELIX_ELECTION_DEFER_FOR_MS` (60 s by default) if it never opened, and that leader stops refusing pre-votes after the same time. One follower's newer ballot no longer ends a working leader's readers; only a newer assignment does. An open that fails with an error such as an I/O error now reports the generation refused once, so the control plane names it again, and so does a fence that meets a newer replica set. The fence on a stream shard's consumer-group logs now reports a newer ballot, a newer replica set or a generation promised to another node the way the records' fence does, instead of retrying forever.
- A leader the control plane names below a ballot it never issued now reports the generation refused, so the control plane names it again above the ballot (#1914). An election that persisted its ballot and never opened used to leave such shards unserved for good: the leader's open or fence was refused for the newer generation, or the assignment was dropped as older than the withdrawn standing, and nothing told the control plane.
- A `Quorum` leader acknowledging by its followers (`majority_ack`, and `fenced_caches` for caches) no longer reports a follower as a promotion candidate before it holds the log the leader inherited. After the replica set changed, the next promotion could otherwise pick a broker that never held an acknowledged write and open without it. The same floor now applies to a cache's counter log, counted from the leader's current stint (#1922).

  When the leader is lost and no live follower holds its log, placement now promotes a caught-up follower on a draining broker instead of leaving the shard without a leader; the drain then moves it off as usual.

  A leader whose replica set changes now keeps naming a follower it has not reached yet by the storage identity it knew it by. Before, that follower was named with none, so after the leader died its fence answer never counted and a failover that needed it stayed closed.
- The control plane no longer keeps its own leader on the recorded replica set
  when that leader was elected on a different one (#1929). It took only the
  election's generation, so its record could name a set the shard never
  opened on, and a later failover could promote from it without records a
  majority of the elected set held. It now names the leader one generation
  up, leaving the elected set for the recorded one, as for any other leader
  elected on another set. A report at the assignment's own generation from
  the named leader on another set is handled the same way.
  Under Raft the adoption change waits for metadata level 27 on every member.
- A broker the control plane has just named leader no longer stands for election against the old leader its routes still name. That standing raised its own ballot past the generation it served, and every `Quorum` write then waited out its timeout while the followers confirmed it. A leader left in that state now reports its generation refused, so the control plane names it one generation up (#1933). So does a leader still fencing when its own copy already holds a newer ballot; until now it stayed closed and reported nothing (#1940).
- A promoted leader whose fence failed no longer spins its replication loop
  (#1941). Once the fence's backoff passed, the retry kept coming due with a
  zero wait whenever the broker could not act on it: until the next routing
  wake when the shard had moved to another leader, and until the route caught
  up when the broker stood for a generation no route names yet. It now waits
  for the route, as the rest of replication does.
- A broker no longer loses its lease during a disk stall. Registration and heartbeats now run on a thread and runtime of their own, so a filesystem journal stall that blocks every worker of the broker's runtime no longer stops lease renewal and gets the broker marked down (#1942). A broker whose main runtime runs nothing for 10 s still stops renewing, so a hung broker's shards fail over as before. Opening a shard's logs (a stream's own, cursor and dead-letter logs, a cache's record and counter logs) and recording where its leadership begins now run on the blocking pool instead of a runtime worker.
  A follower opening a new shard's logs for a leader's first batch, fence or bootstrap does the same, as do registering a durable stream, a follower recording the generations of the records it copied, and the durable mark write after each flush (now on the log's flush thread). The broker's log lines are written to stdout from a thread of their own, so a slow disk under a redirected stdout no longer blocks the worker that logged; no line is dropped, and the queue is written out on a clean exit or a panic (a `SIGKILL` can lose the last few lines still queued).
- A cache delete racing a put to the same key now reports the value it
  actually removed (#1943). It read the key before the put had applied, so it
  could answer with the value from before the put while the log, and every
  replica, deleted the put's value. No data was lost; only the delete's answer
  was wrong.
- While one broker is down, `Quorum` writes to the brokers still up no longer
  time out under a steady load (#1944). Every append made the replication
  driver ask for a pass on each shard with a follower behind, which with a
  follower down is every shard it follows, and those passes took the slots
  from the shards with writes waiting. An append now asks only for its own
  shard's pass and for shards owed a mark that a follower can still answer
  for; the tick retries the rest.
- New shards in a bulk create are routed as soon as each one opens. The routing feed opened a pass's new shards one after another and published the routes only after the last, so with hundreds of streams created at once a shard ready early could not take publishes for many seconds, and its followers refused its leader's fence until their own pass finished (#1945).
- A follower fenced for a candidate's ballot refused every batch from its leader for the rest of the generation, so the shard ran one copy short, with one less failure to spare. If the candidate withdrew, nothing renamed the shard, so that copy never rejoined. The leader now reports its generation refused once the follower's ballot has lasted 10 s, carrying that ballot, and the control plane names the same leader past it, so the follower takes batches again. A leader left without a majority by such ballots used to report at once, which could depose a candidate that was about to open; it now waits the same 10 s, then carries the ballot, or its own copy's ballot when that one is higher (#1949).
- An open leader that answered a candidate's higher fence stopped serving, and if that candidate then withdrew, nothing reported it, and only per-shard suspicion would stand again, after `FELIX_SHARD_SUSPECT_AFTER_MS` (120 s by default). The leader now reports its generation refused once that ballot has lasted 10 s, with the ballot in the report, and the control plane names it again one past that ballot, where its fence can complete. A leader still fencing below such a ballot reports it the same way, after the same 10 s. This needs Postgres migration `0043` or, under Raft, metadata level 28 on every control-plane member; below it the leader is named one generation up, as before, and each such rename now waits the same 10 s (#1951).
- A broker the control plane marked down no longer serves again on its old routes. Its lease now comes back only once its routes include every assignment change made before its first heartbeat back: the heartbeat answer carries the assignment feed's position (`assignment_seq`), and the routes must reach it, so a read answered by a control-plane member that has not applied the move does not count. The assignment watch makes that read at once. Before, a long-poll lost in a partition could leave a shard that moved while the broker was away routed to it at the old generation for up to 30 s, next to the new leader (#1955).
- A shard whose fence finishes while the routing feed ends a pass starts serving straight away. The feed read the set of shards it serves and published it after letting go of the lifecycle lock, so a fence finishing in between was overwritten by the older set and the shard answered not ready until the next pass (#1962).
- A replicated `Quorum` leader that heard from no majority for a lease
  duration, while its lease was lapsed, refused every reader of the shard for
  good, even after its followers answered again and it went on acknowledging
  writes (#1964). That ending now lasts only until a round at the same
  generation is confirmed. A follower naming a newer
  leader still ends the shard's readers for good.
- A shard whose leader refuses its generation (it promised it away, or already accepted a newer one) while a move is still copying to its destination no longer goes unserved until the 30-minute move timeout. Placement drops the move and names the leader again one generation up, as it does outside a move (#1965).
- A leader elected at a generation the control plane then adopted no longer stays unserved after its broker restarts under `joint_fence` (#1966). It keeps the set it stood on, from an older generation, so its fence could not learn the set before and waited. When its own ballot and start record are at that generation, nothing is pending on the route, and the kept set names exactly the route's set on the same copies (with at most the set it left on those copies beside it), it now reports the set unknown and placement names it again one generation up, as for a leader restarted at a generation it opened before `joint_fence` was finalized. A ballot with no start record, as a withdrawn standing leaves, still waits.
- A follower now stores the record batches on one peer stream side by side, up
  to 16 at once per stream, 64 per peer node and 256 across the broker, and
  answers each as it finishes (#1968). Stored in turn, a batch waited behind every batch ahead of
  it on its stream, so under load a leader's round trip to a follower grew far
  past the follower's store time. Bootstraps and rebuilds are still answered
  in turn. Per-shard order is unchanged: a leader has one batch in flight per
  follower and log.
- An open leader's regular replica reports no longer replace the refusal it reported, so the control plane names the shard again as intended (#1969).
- A replica standing for election could take its ballot on a replica set it
  no longer kept (#1970). It checked the set once, before its pre-votes, and a
  fence or batch from another leader could give its copy a newer set with a
  change pending while the round ran. The candidate now writes its ballot
  only if the copy still keeps the set it checked, and a copy refuses a set
  from a leader it has promised past. Both checks take the same lock, so a
  set and a candidate's ballot never interleave.
- Failover no longer promotes a follower on a broker that has just deregistered. Until that broker's lease ran out, placement counted it as draining, and the fallback that promotes a draining follower when no live one holds the log could pick it. The shard was then assigned to a stopped broker. It now waits for a running broker that holds the log (#1977).
- Placement no longer names a leader that has deregistered at a new generation. When a move off such a broker gave up after the fence (the destination died or the fence timed out), a fenced set was trimmed or a follower seated, no other copy could take the shard after the leader drained, or the broker refused a generation promised to an elected replica, placement gave the shard back to the departing broker at a new generation, which it might not live to serve. The shard now waits until another caught-up copy can take it or the broker's lease runs out and it fails over (while a follower is being seated, only the lease ends the wait). An operator's cancel still hands the shard back (#1982).
- A lease renewal no longer waits seconds for its replication pass while a broker
  creates shards in bulk. A shard with a fresh append now starts ahead of new
  shards' first passes, and an append wake no longer reads the whole routing
  table, which had taken about half of the replication task under load.
- A state read on a `Quorum` stream no longer misses a commit whose event readers can already see. A broker that gave up a shard dropped the commits it held for the mark but kept its state view; when it led the shard again and a later generation committed those records, the view was never rebuilt with them. The view is now dropped and rebuilt from the log whenever the stream moves past records that never reached it, and a broker about to lead the shard moves the stream up to its log's tail first, whether or not it writes a generation-start record (#2010).
- A shard the control plane moved can elect a leader again while the control plane is down. Its followers kept the move's older sets until the next set change and refused to stand on them, even after the moved shard had opened (#2012).
- A leader the control plane renamed past a withdrawn standing's ballot no longer leaves its joint fence pending for minutes because no set at the skipped generation was known (#2024). A placement write that lands more than one generation up now records the generation it replaced (`previous_generation`, metadata level 29, Postgres migration 0045), and the broker's watch takes that assignment's set as the one the fence leaves. Below level 29 nothing is recorded and the fence waits as before.
- A broker that restarted after an unclean crash no longer reads its own election ballot as proof that it led the shard before the crash. It used to refuse every other candidate's fence and give the generation up, so a set of three with its leader down could not elect anyone until the control plane came back. A copy that may be short of what the broker acknowledged before the crash no longer stands for election, since it could not lead what it won (#2025).
- A broker back from an unclean crash no longer counts its copy as checked by a newer leader after the first batch that leader ships. It waits until the copy holds a record of that leader's generation, which comes after everything the leader holds. Before, a crashed leader that had only part of its lost records shipped back could win an election with an empty copy's vote and lose a record it had acknowledged (#2029).
- A leader whose fence finds its generation promised to a candidate that withdrew no longer waits forever (#2046, and the second shape of #2047). The fence reports the generation refused once the promises leave either set short of a majority, every refusal carries the newest ballot the leader learned, and a replica that answers ahead ends the fence refused instead of pending. The control plane keeps a failover's copy pins across renames of the same leader until it serves, and under `joint_fence` renames past a ballot only at metadata level 29.
- A leader that keeps serving into its next generation no longer stays closed when that generation re-admits a member after two members crashed uncleanly (#2047). Under `joint_fence` its fence needs only promises and takes no tail. It counts an answer from a copy it does not expect only when the answer attests a kept ballot (`FenceKeptOk`, a new peer kind negotiated with the `KEPT_BALLOTS` capability): the copy's ballot named that leader at the generation before, and its directory kept every ballot. A copy doubted after an unclean crash answers and attests only then. A broker treats its ballots as kept only when the control plane's record names the storage id its directory had before the crash, and the directory never replaced a lost copy, which a new `lost-copy` marker records. A wiped or restored directory, or a start from the control-plane view, never attests. A failover after the same two crashes still waits for `felixctl placement abandon`.
- A `Quorum` publish, cache put or counter add whose wait carried over to a newer generation is no longer acknowledged once that generation's promotion dropped its records (#2048). The wait checks that the log still holds the write's offsets at the generation it was written at, and refuses records a promotion took unlabelled after a cut; otherwise the client is told the outcome is unknown. Before, the newer mark passing the offset was enough, so a write a promotion's catch-up replaced could be acknowledged. `felix_kafka::WritePermit::holding` now takes the generation the write was admitted at, and `Cluster::await_consistency` receives it.
- A follower no longer keeps a dead leader's uncommitted record under the new leader's when the stale record is larger (#2062). The follower compared a resent batch against what it held using a read sized from the leader's records, so a larger stored record cut the read short and the rest of the overlap went unchecked. It now compares every overlapping offset, and refuses the batch for a retry when it cannot read one.
- A leader that gave its copy up after a crash no longer stalls a shard for good: a probe that ran past the generation the copy accepted can reclaim it at the next generation, and a follower that answers but does not vote counts as having no position, so a shard that could lose records is reported held and can be abandoned (#2066).
- Starting without the control plane (`FELIX_START_WITHOUT_CONTROLPLANE`): a data directory restored from an older copy no longer starts from its control-plane view and votes on its old ballots. Every start now writes a run witness to `/dev/shm`, and a start from the view needs the witness to name the directory as the last start left it, in the same boot. A restored directory, a reboot, a fresh container or a new machine or pod waits for the control plane instead; a process restart, or a container restart inside a live Kubernetes pod, keeps the witness. Platforms without `/dev/shm` never start from the view.
- Placement no longer drops a follower from a shard's set when a move to that follower is given up because it went down or halted before the fence. The set goes back to what it was before the move, so a shard whose only full copy is on that follower can still open (#2088).
- A broker leading a shard again right after dropping its held batches ends the shard's old readers and rebuilds its state with the dropped commit. Before, if the hold's release task had not run yet, leading again was skipped: a reader stayed open on the old log and a state read could miss the dropped commit. Leading again waits at most a second for that task; a release still fanning out to a slow subscriber under `Block` keeps the shard closed until a later promotion pass.
- felixctl now names the flag and the missing path when a `--token-file`, `--controlplane-token-file`, `--ca-file` or `--controlplane-ca-file` file does not exist, with a hint for the dev compose stack. The `felix-dev-ready` message and the Docker Compose page now list the installed-felixctl setup as numbered steps.
- A copy with no promise on disk keeps the control plane's confirmed answer fresh after it answers a leader, not only after it refuses one. Under elections a leader retrying every 2 s was refused `StaleRoute` ("reading the control plane's assignment") every other round, and two such copies refused in alternate rounds never took one fence together.
- With the unified fence on, a broker started from its control-plane view while the control plane was down now
  attests its copies once the control plane answers and the restore check passes. Before, it attested nothing for
  the rest of the process, so a shard whose leader died could not elect a new one without it.
- The C# client no longer reports a missing record key as an empty one: `FelixEvent.Key` is null for a plain record again, as documented.
- Placement no longer starts a move, or fences a staged one, off a leader that has deregistered. The fence named the stopped broker at a new generation, and once its lease ran out the move's destination, often the only caught-up follower, could not be promoted, so the shard stayed without a leader.
- A failover after an elected leader crashed no longer names the followers that leader had not reached with an empty storage identity. The control plane names them by the identity the shard's previous report named them by, so their fence answers count and the shard can open again.
- A cluster client's group calls, commits, conditional publishes and state reads no longer keep following a redirect to a broker that will not connect. The target is left alone for 5 seconds and another broker is asked for the shard instead. Plain publishes are unchanged.
- A joint fence leaving a set with a staged learner no longer stalls when one voter cannot answer, for a leader that counts by attestation (`UNIFIED_FENCE`). It needs a majority of the set's voters and half of the set with its learners, which still meets every majority an acknowledgement on that set could have used, and it no longer asks a learner the route does not name. With `FELIX_UNIFIED_FENCE=0` the fence counts as before.
- A shard moved under `replica_election` no longer stops taking acknowledged writes for the pending-set timeout (10 minutes) when a member of its new set restarts on new storage before the change completes. Placement drops the pending change at once and holds the member as a learner until it is level (`pending_set_member_replaced`).
- A shard move given up without cutting over, whether abandoned, timed out, halted or cancelled, no longer drops its destination from a set of three copies. A leader with no earlier pass counts the destination toward the quorum, so a record could be acknowledged on the leader and the destination alone, and an unclean crash of the leader after the drop lost it. The set now stays one copy above its replication factor until a trim fence takes it back. A failover from a dead leader keeps the destination in such a set too, where dropping it left the promoted follower unable to fence.
- A fenced shard move whose leader crashed uncleanly before it reported drained no longer waits out the fence timeout, which restarts with every control-plane restart. Once the leader reports that it gave its copy up at the move's generation, placement ends the move at once and names the leader again, keeping the destination in the set; its broker leads only if no follower is ahead of its copy, and otherwise the shard fails over, the move's destination included.
- The nightly build moves the `nightly` tag and release with the release bot
  App's token. The workflow's own token cannot point a tag at a commit that
  changes workflow files, so the tag stayed on an old commit after any such
  change.
- Image signing retries up to three times when the transparency log answers
  that an equivalent entry already exists, instead of failing the release.
- Placement re-admits a replaced copy into at most 16 shards a pass and none while paused, renames stuck leaders only from the placement lease holder, and no longer counts a follower wiped since it was named toward the majority a rename needs. Postgres also refuses a mount on a non-durable stream in the schema (migration 0044).
- A `Quorum` shard whose leader is lost while a move is fenced toward a follower is no longer left unplaced when that follower is the only one holding the log. Failover now promotes the move's destination when its broker reports that it fences every change of leader (`fences_every_change`, reported by every broker with the fence on) and the destination is a member of the set; it fences a majority and takes their tails before it serves.
- Peers that close a QUIC connection normally no longer make the broker log a stats dump and a warning per open stream. A normal close is one short info line, stream failures after a close log at debug, and real failures log with their cause.
- A wiped copy re-admitted as a learner no longer stays one for good when its
  leader crashes before reporting it caught up. The given-up leader's probe now
  lists, in `holds_start`, every follower whose copy holds the start of the
  generation it gave up, on every log of the shard. Placement then admits the
  learner and can promote it. Before, such a shard could wait as
  `NoCaughtUpReplica` until an operator abandoned it.
- A leader that answered a candidate's fence and released its shard, while the control plane still named it, reported nothing once that candidate withdrew. The control plane then waited out its 70 s stuck bound before naming anyone, so the shard was down for over a minute with the control plane up. The released leader now reports its generation refused, with the candidate's ballot, once its own copy has held that ballot for 10 s without the candidate's generation starting there, and the control plane names it past the ballot. Found by simulation seed 7.
- Learner copies under elections stay backed by fresh confirmed reads however many a broker holds: the reads go up to 64 shards per control-plane request through the new `POST /v1/shard-assignments/confirmed`, instead of one shard per request with 16 in flight. A control plane without the form is read one shard at a time, as before.
- Confirmed reads go through `ControlPlaneLink`, so the simulator backs learners as a broker does instead of refusing every batch to them.
- A replica's refusal carries its reason as fields (`RefusalReason`, peer capability `REFUSAL_REASONS`) that a leader reads instead of parsing the detail text; refusals to and from older peers are unchanged.
- The candidate loop no longer opens a quiet cache shard's log while scanning for stuck shards, and a panicking election round no longer leaves its shard in flight for good. The replica's election paths open logs off the runtime worker.
- A copy whose storage id rotated after an unclean crash, with every ballot kept, now answers a fence leaving a set that still names its old id as a voter of that set, instead of refusing as a wiped copy. A move whose other voter crashed this way no longer leaves the successor's cut-over fenced short forever. The start records the rotated id in a new `rotated-ids` file under the data directory; a restored or wiped directory records nothing and still counts only once readmitted.
- A broker with durable storage reports ready, and registers with the control plane, only after every listener is bound. Before, the catalog could seed before the broker-internal listener was bound, so a broker that then failed to bind its internal port had already said ready and exited looking like a crash; the cluster harness waited out its 90 s registration budget instead of starting it again. The harness now also fails start-up at once, with the broker's log, when a broker exits while it waits for registration.
- Reading a data directory's storage id and its replaced-storage marker now goes through the same filesystem seam as writing them, so the simulator no longer sees every restarted broker as having lost its copy.
- A copy that may have lost acknowledged records in an unclean crash now stays untrusted in its fence attestation after a later clean restart, until a leader vouches for it through its mark. A copy a broker led before such a crash is refused to older callers after it takes a newer leader's ballot and the broker restarts cleanly. Both are kept in a new `copy-trust` file at the durable root, written before the storage id rotates.
- A follower back from an unclean restart on an idle `Quorum` shard is trusted again without a client write. The leader sends a level follower its last record again with the current commit offset, once per follower process, so the copy can count toward a later fence instead of stalling it.
- A pass that opens many new shards no longer routes the ones it leads before they serve (#2132). Replication started work for every led route it saw, so a bulk create's unopened shards held its pass slots and delayed publishes to shards that already took writes. A bulk create now routes a shard this broker leads only once it serves, and the RF 3 failover burst is faster than in 0.6.2.

### Performance
- A plain QUIC publish is answered once it is durable and in the replay ring,
  before it is fanned out, so the ack no longer waits for the subscriber
  loop. The fanout keeps the batch's commit turn, so delivery order is
  unchanged. `Quorum` streams, the `Block` queue policy, and idempotent,
  forwarded, conditional and Kafka publishes still answer after the fanout.
  On a CPU-bound host subscribers still slow the publisher: the CI fanout
  cell (100 subscribers, 4 vCPUs) is unchanged at about 1,190 acked
  publishes/s (#1771).
- Fanout counts queue depth once per publish rather than once per subscriber,
  a lone record goes out in the frame its subscribers share instead of being
  encoded per subscriber, and the subscriber lanes no longer look up a
  labelled metric on every delivery (#1771).

### Documentation
- The README of each client package (`felix-client` on crates.io, PyPI and npm, `Felix.Client` on NuGet, `libfelix`) now has the same sections in the same order: install, a connect, publish and subscribe example, configuration, errors, supported platforms and documentation links. The samples match the 0.7 API and compile, links are absolute so they work on the registries, and the `felix-capi` README no longer implies a crates.io package.
- The `cosign verify` example on the Kubernetes page names the
  `GetFelix/felix` workflow that signs the images.
- The election and fence docs now say they follow the prepare and promise steps of Paxos, with sources, and the system design page no longer says no consensus runs between brokers.
- A Correctness Evidence page lists what the formal models, simulator, history checker and scale runs check, how much of each runs, the defects they found and how to rerun them.

### Performance numbers
Measured against v0.6.2 on GitHub-hosted runners, the same build of each, alternating rounds (medians):

- One broker: throughput within noise in every cell, from -2.7% (1 KiB, batch 64, one subscriber; that cell has measured +8.9% in an earlier run) to +4.4% (256 B to 100 subscribers). Single-message publish latency is unchanged, about 100 us at p50 and 130 us at p99 for 256 B.
- Three brokers, RF 3, majority ack, steady publishing: throughput +11 to +13% at 1 KiB and +4% at 64 KiB, with lower median latency in every cell.
- Three brokers, RF 3, publishing while shards are created in bulk and promoted: 2.5 times the throughput of 0.6.2 at 1 KiB and 1.8 times at 64 KiB, with p99 falling from 71-321 ms to 22-42 ms.

### Known issue
- On CI hardware with three brokers sharing one disk, the p99 latency of steady 64 KiB publishes to an RF 3 stream rose from about 16 ms to between 21 and 50 ms, depending on the runner's disk, after a replication scheduling change (#1801). Throughput and median latency are unchanged, and 1 KiB publishes are unaffected. It is being re-measured on separate machines and is tracked in #2148.

## [0.7.0-preview.2] - 2026-11-01

0.7.0-preview.2 adds the conditional head trim: a client can now remove the
oldest records of a stream, but only at the tail it expects, so a stale caller
is refused instead of cutting data it has not seen. It works through `felixctl
stream trim` and the Rust, C, C#, Python and TypeScript clients (`trim_before`),
survives a leader change, and needs a broker and fleet that have turned on the
`head_trim` feature. The Rust client's `Client` is now the cluster-aware client
(a breaking rename for Rust callers; the migration steps are below), a client
given several broker addresses tries the next one after 250 ms instead of
waiting out a silent one, and a failed `publish_if` or `commit` now says whether
it may have written. A just-promoted `Quorum` leader refuses reads and `Latest`
subscribes with a retryable `not_ready` until a majority holds its first record
(#1718). The replica-set change work for #1009 lands here switched off: its
control-plane, replica and fencing pieces ship dormant until a fleet can
finalize them.

### Added
- The control plane adopts a leader that a shard's replicas elected under
  `replica_election` (#1009). A broker's replica report can name its election
  (`elected`); on the set the control plane records the broker becomes the
  leader at the elected generation, on any other set only the generation is
  taken, and every later generation is above it. Promotion on the followers'
  word waits `FELIX_SHARD_ELECTION_HOLD_MS` (10 s) under the feature. Nothing
  changes until `replica_election` is finalized, which no broker supports
  yet. Under Raft adoption takes metadata level 21.
- Joint fences, dormant behind the `joint_fence` fleet feature, which no fleet can finalize yet: a leader whose replica set changed fences a majority of the set it leaves as well as of the new one before it serves, never counting a learner, and the generation right after one a broker serves is fenced too (#1009).
- While a replica set change is pending, a leader acknowledges a record only when a majority of the new set and a majority of the set being left hold it, and reports its generation-start record as started so the control plane can take the new set (#1009). Dormant behind the `joint_fence` fleet feature, which no fleet can finalize yet.
- The control plane keeps a cut-over's new replica set pending under
  `replica_election` (#1009). The old set stays the control plane's until the
  leader reports its generation's start record acknowledged on a majority of
  both, and a failover, a cancel, a consistency change or
  `FELIX_SHARD_PENDING_SET_TIMEOUT_MS` (ten minutes) drops it. Nothing changes until
  `replica_election` is finalized, which no broker supports yet. Postgres
  runs migration `0038`; under Raft it takes metadata level 21.
- Replicas keep the replica set they answer at, refuse a fence or batch on an older set (`StaleSet`), refuse a candidate while they still hear their leader, and a leader that answers a newer fence stops counting. Dormant: only between brokers run with the test switch `FELIX_INTERNAL_ELECTION` (#1009). Internal frames that wrap a batch no longer copy its body.
- The C ABI, C#, Python and TypeScript clients send the conditional head
  trim, step 8 of #1662. `felix_client_trim_before` fills a
  `FelixTrimOutcome` (a stale tail is an answer with `trimmed` false and the
  tail); `FelixClient.TrimBeforeAsync` returns a `ConditionalTrim`; Python's
  `trim_before` (sync and async) returns a `ConditionalTrim` and TypeScript's
  `trimBefore` resolves to one. A broker without `FEATURE_HEAD_TRIM` is refused
  locally: `FELIX_STATUS_UNSUPPORTED`, `FelixStatus.Unsupported`, Python's
  `TrimError` and TypeScript's `TrimError`. A trim that timed out is
  outcome unknown in every binding. `client-fixture` gains a `trimmer_token`
  and a `trim_stream`, finalizes `head_trim`, and four `head_trim.*`
  conformance scenarios cover the bindings. The bindings' cursor errors still
  carry only the floor, not the trim's headers.
  A publish refusal other than a stale tail, answered to a trim, is now a
  `BrokerError` (`invalid_request`) instead of a `PublishRefused`.
- The broker writes a conditional head trim in process, the third piece of
  #1662. `Broker::trim_before_at` appends the trim record only at the tail
  the caller expects, refuses a floor past the record, a stale no-op and a
  stream holding atomic commits, and drops the replay ring's entries below
  the floor in the record's turn. Every reader now starts at the readable
  base, including group cursors and the Kafka listener's fetch and earliest
  offset, and `CursorTooOld` carries the setting trim's headers.
  `StreamLog::base_offset` is now `physical_base`, beside `readable_base`.
  A trim is answered only once the ring has it, and a no-op on a `Quorum`
  stream waits for the committed mark, and a trim's waits end in
  `TrimTimedOut`. Nothing on the wire writes a trim yet.
- The Rust client and `felixctl` send the conditional head trim, step 7
  of #1662. `Client::trim_before` and `Connection::trim_before` take a
  shard, the new floor, the expected next offset and optional headers. A stale
  offset comes back as `ConditionalTrim::Refused { tail }` and is not retried;
  a timed-out trim is a `BrokerError` with `OutcomeUnknown`; a broker without
  `FEATURE_HEAD_TRIM` is refused locally with `TrimError::Unsupported`.
  `SubscribeCursorError` gains `trim_headers`, so it is no longer `Copy`.
  `felixctl stream trim` prints where the trim landed and where reads start.
  A cluster test shows a trim and its floor surviving the leader.
- Storage applies a trim record's floor, the second piece of the conditional
  head trim (#1662). Once a trim is durable, and committed on a `Quorum` log,
  `read_range` below its floor returns `Trimmed` with the trim's headers,
  `DiskLog::readable_base` reports where reads start, and the sealed
  segments below the floor are deleted in the background. The floor is
  derived from the trim records and rebuilt at open, with a new `head` file
  as a cache. `read_range` now returns a `ReadPage` whose `next` says where
  to carry on, since a page can be empty below the tail when only trims
  remain. Nothing above storage writes a trim yet. See
  `docs/durable-storage.md`, "Conditional head trim".
- Storage has a trim record, the first piece of the conditional head trim
  (#1662). It is a new record kind that holds a floor and the caller's
  headers, and it needs segment format v7. A normal read leaves trim records
  out, and `read_range_with_trims` returns them. Nothing writes one yet, so
  a log stays on v6 or older and its bytes are unchanged. See
  `docs/storage-format.md`, "Trim records".
- Replication ships head trims, the fourth piece of #1662. A trim record
  travels with mark byte `5` and its floor, and a follower of a `Quorum`
  stream applies the floor only once the leader's commit offset passes the
  record. A promoted leader raises its log's commit offset before it
  publishes the quorum mark, so a trim it inherited applies before its first
  read. A new fleet feature, `head_trim`, gates trims in a cluster, and a
  new peer capability, `HEAD_TRIM`, keeps a batch holding a trim from any
  follower that did not offer it; shipping counts that as the
  `trim_unsupported` outcome of `felix_broker_replication_shipped_total`, and
  logs it at most once a minute. Trims now fail closed:
  `Broker::allow_head_trims_when` replaces `set_replication_enabled`, and a
  broker refuses every trim with `HeadTrimNotEnabled` (formerly
  `TrimNotReplicatedYet`) until startup says it runs alone or its fleet has
  finalized `head_trim`. A new cluster finalizes `head_trim` at its first
  registration. `mark_to_wire` no longer fails, and `UnshippableMark` is gone.
- Clients can send a conditional head trim, the fifth piece of #1662.
  `trim_before` names a shard, the floor and the expected tail, and is
  answered with `trim_ok` (where the record landed and the new floor) or
  `publish_refused` with `offset_mismatch`. It is negotiated as
  `FEATURE_HEAD_TRIM`, the fifth bit of the extended feature word. Two new
  error codes, `feature_not_enabled` (number 18) and `stream_has_commits`
  (19), and the reasons `trim_past_tail`, `not_durable` and `trim_timed_out`
  name each refusal. `subscribe_cursor_error` carries `trim_headers` below a
  trim's floor, only to a client that offered the bit. A new action,
  `stream.trim`, allows it, and `stream.manage` grants it too; the control
  plane mints `stream.trim` into broker tokens only once the fleet has
  finalized `head_trim`. The first trim writes a `head-trimmed` marker in the
  data directory, and a broker holding it refuses to join a fleet that has
  not finalized `head_trim`.

### Changed
- A client given several broker addresses no longer waits out a silent one
  before trying the next (#1232). `Connection::connect_any` and a
  `Client`'s connect and reconnect start each next address 250 ms after
  the one before it, or at once when that one fails. The first to connect wins
  and the rest are dropped. The Python, TypeScript and C bindings inherit this.
- **Breaking: in the Rust `felix-client` crate, `Client` is now the cluster-aware
  client** (#1470). Applications should always use it: it sends each request to the
  broker that owns the shard and reconnects when a broker fails. A plain
  connection to a cluster forwards publishes for shards its broker does not lead,
  which cut in-memory throughput 2.4x and durable quorum-acked throughput 4.4x in
  the v0.6.0 three-node run. The old single-connection type is now `Connection`,
  kept public for tools that address one named broker. The Python, TypeScript, C
  and C# clients already exposed the cluster client under the name `Client`, so
  only Rust callers change.

  Migrating:
  - Rename in this order, or the second rename undoes the first: first `Client`
    to `Connection`, then `ClusterClient` to `Client`.
  - After both, `use felix_client::{Client, Connection}` brings in the
    cluster-aware client (was `ClusterClient`) and the single-connection type
    (was `Client`). `Client::connect(&seeds, server_name, config)` and
    `Client::connect_seeds` keep their arguments.
  - Code that held one broker address should move to `Client` with that address
    as the only seed; a single broker needs nothing else. Use
    `Connection::connect(addr, server_name, config)` only for tools that
    address one named broker.
  - `ClusterSubscription`, `ClusterCacheWatch` and the other `Cluster*` types
    keep their names.
- A failed `publish_if` or `commit` now says whether it may have written. The
  Rust client wraps any failure after the send, other than a coded refusal, in
  `AckLost`, and
  `felix_client::outcome_unknown` is true for that and for a broker error
  classed `outcome_unknown`, false for a refusal, validation error or
  `forbidden`. A multi-record `publish_if` on a `Quorum` stream is documented as
  not all or nothing: after an unknown outcome any prefix may exist, so re-read
  from the expected offset. Use `commit` for a batch that must be all or
  nothing. The Python, TypeScript and C bindings already map `AckLost` to their
  outcome-unknown error, so they inherit this. (#1630)
- An RF 2 shard kept closed because the failover's fence ids name a copy
  beside the set of two now says so (#1635). The crashed leader's copy logs a
  warning naming the extra id (a staged or joining successor the failover left
  out), counts
  `felix_broker_fence_refused_ids_beyond_two_total`, and its refusal reaches
  the promoted leader's `felixctl inspect shard` reason.
  A fence refusal's detail now shows there in general. Replication itself is
  unchanged.
- A crashed leader takes a fence under the set-of-two exception only when the fence is at the failover's generation and comes from that set's leader (#1638).
- Built with Rust 1.99.1; the minimum supported Rust version stays 1.97.

### Fixed
- A `Quorum` leader that was just promoted no longer answers a `stream_read` with an empty page, or starts a `Latest` subscribe at offset 0, before a majority holds a record of its generation. It refuses them as `not_ready`, which is retryable (#1718).

### Documentation
- The shard model now covers a staged destination that votes beside an RF 2
  failover (#1635). A leader restarted cleanly counts the staged copy toward a
  `Quorum` write, so the promoted leader's refusal of the crashed leader's
  fence is what keeps that write. The model checks that today's fence ids keep
  it and that leaving the staged copy out of them loses it.
- docs.getfelix.dev now serves the newest stable release's docs at the root and
  the upcoming release's docs (from `main`) under `/next/`.

## [0.7.0-preview.1] - 2026-10-29

0.7.0-preview.1 is the first 0.7 release. Python and TypeScript now wrap the
Rust client's conditional writes, idempotent producers, group administration
and reads, and every binding takes the reconnect attempt count, deadline and
backoff. Cache and group calls in `ClusterClient` follow `ReconnectPolicy`, and
a cluster cache watch survives the death of its broker. Replication fixes close
several ways an RF 2 shard could stay closed or hold an acknowledged record on
its leader alone during a failover, replacement or cancelled move (#1486, #1487,
#1574, #1616, #1628), and a wiped broker no longer helps a deposed leader back
in (#1332). A client stream the broker has stopped reading no longer stalls the
rest of its connection (#1478). Each GitHub release now carries prebuilt
`libfelix` archives, and a Grafana dashboard and Prometheus alert rules ship in
`deploy/observability/`.

### Added
- Python and TypeScript wrap the Rust client's conditional writes (#1605): `cache_put_if`, `cache_delete_if` and `cache_get_versioned`, `publish_if` and `commit_if`, and the named-shard forms `commit_on_shard`, `commit_if_on_shard`, `publish_if_on_shard` and `state_get_on_shard` (camelCase in TypeScript, on `Client` and `AsyncClient` in Python). A refused write is a typed result (`CacheConditionResult`, `ConditionalWrite` with the shard's `tail`), not an error, and a write whose answer was lost is never resent. Both bindings claim `commit.expected_offset_refuses_a_stale_write`, `explicit_shard.commit_lands_on_the_named_shard` and `publish_if.*` in the conformance suite.
- Python and TypeScript wrap the Rust client's consumer-group administration (#1605): `group_extend`, `group_seek`, `group_create`, `group_describe` and `group_delete` (camelCase in TypeScript, on `Client` and `AsyncClient` in Python). Create and seek return a `GroupPosition` (`offset`, `moved`), describe returns a `GroupInfo` (`committed`, `tail`, `in_flight`, `owed`, `dead_letters`, `lag`), and extend returns how long the claim now stands. Both bindings claim the new optional `queue.group_*` scenarios in the conformance suite.
- Python and TypeScript wrap idempotent producers, named-shard publishes and keyed at-least-once (#1605). `Client.producer()` (`AsyncClient.producer()` in Python) returns a `Producer` with `publish`, `publish_batch` (with a routing key), `publish_batches`, `abandon_in_doubt`, `id` and `id_for`, and `close`. A batch that got no answer is in doubt: the same call again goes out under the same sequence and lands once. A broker refusal is a `PublishRefusedError` carrying the Rust `PublishRefusalReason` (`reason`, `expected`, `tail`, `node_id`, `addr`) and ends the producer on that stream. `publish_on_shard` sends a batch to a named shard, and `at_least_once` now takes a routing key and re-sends to the key's shard. Both bindings claim `explicit_shard.negotiated`, `explicit_shard.out_of_range_is_refused`, `ack.carries_the_offset` and `retry.idempotent_producers_re_send_ambiguous_outcomes` in the conformance suite, and the fixture's bare broker now counts named-shard publishes.
- Python and TypeScript wrap the rest of the Rust client's reads and group calls (#1605): `watch_cache_sharded` (a prefix watch merged across every shard of a cache, with per-shard resume offsets and a state-complete marker on retained watches), `offset_for_time`, `read` (pages of committed records), `group_nack_after`, `group_dead_letter`, a `visibility` option on `group_poll`, and the stream-wide `group_seek_stream`, `group_create_stream`, `group_describe_stream` and `group_delete_stream`. The audit against the Rust client also added `subscribe` on a named shard, `publish_batch`, `publish_records` (a per-shard `BatchReport`), `group_sharded`, `refresh_topology`, `connections_per_node` and `start_offset` / `live_offset` on subscriptions. Both bindings claim the new optional scenarios in the conformance suite.
- The Python, TypeScript, C and C# clients take the reconnect backoff and max backoff, as the Rust client always has, with the Rust defaults (200 ms and 2 s) when unset: Python `reconnect_backoff` and `reconnect_max_backoff` in seconds, TypeScript `reconnectBackoff` and `reconnectMaxBackoff` in milliseconds, C `reconnect_backoff_ms` and `reconnect_max_backoff_ms`, C# `ReconnectBackoff` and `ReconnectMaxBackoff`. Every wait is capped at the max backoff, as in Rust. `FelixConnectOptions` grew two fields after `reconnect_deadline_ms`; callers built against the older header keep the defaults.
- Every client binding takes two reconnect options, with the Rust defaults when unset: an attempt count (Python `reconnect_attempts`, TypeScript `reconnectAttempts`, C `reconnect_attempts`, C# `ReconnectAttempts`) and a deadline for one retried call across all its attempts and waits (`reconnect_deadline` in seconds, `reconnectDeadline` in milliseconds, `reconnect_deadline_ms`, `ReconnectDeadline`). `FelixConnectOptions` grew two fields after `token_release`; callers built against the older header keep the defaults. The conformance catalogue gains `retry.deadline_bounds_an_operation`.
- Each GitHub release now carries prebuilt `libfelix` C libraries, shared and static with `felix.h` and a `LINKING.txt`, for Linux, macOS and Windows on x64 and arm64.
- A Grafana dashboard and Prometheus alert rules ship in `deploy/observability/`. The Helm chart renders the rules as a `PrometheusRule` when `prometheusRule.enabled` is set (off by default). `task docs:evidence` fails when either references a metric the code does not register.

### Fixed
- Deleting a stream now deletes its offloaded copies (#1209). With
  `FELIX_DURABLE_OFFLOAD_DIR` set, a broker retiring a deleted stream's shards
  removes every copy their manifests record, and anything else under the
  shard's prefix for that node, before it moves the local directories out of
  service. Copies left by a delete from an earlier release stay.
- A broker whose data directory was wiped no longer takes a deposed leader on
  the word of a lagging control-plane member (#1332). Its routing view is
  seeded from whichever member answers, which under Raft can still name a
  leader already replaced, and its vote could then complete that leader's
  majority. A copy with no election promise on disk now also checks the
  shard's assignment as the control plane's Raft leader confirms it, through
  the new `GET /v1/shard-assignments/confirmed`, before it takes a leader. A
  control plane without the route leaves the routing view to answer as before.
- A client stream the broker has stopped reading no longer stalls the other streams on its
  connection (#1478). `pub_stream_recv_window` now defaults to a quarter of the connection
  window (4 MiB with the defaults) instead of the whole of it, so a stopped stream holds only
  its share of the connection's flow-control credit. The connection window still follows the
  publish budget (#923). A stream window below `max_frame_bytes` is now accepted, since the
  broker reads a frame as it arrives. Set `FELIX_BROKER_PUB_STREAM_RECV_WINDOW` to restore
  the old value.
- An RF 2 shard no longer stays closed after its leader crashes right after a
  set change (#1486). The failover named every copy the leader's last report
  did, and that report could predate the change and name a copy already
  dropped. The crashed leader of a set of two then refused the new leader's
  fence until the operator ran `felixctl placement abandon`. A failover now
  names only copies in the old set or the new one.
- A failover right after an RF 2 replacement seats its newcomer no longer leaves
  the shard closed (#1487). While the old leader had not yet reported at the
  seat's generation, a record could be on it and the leaving copy alone; the
  failover now keeps the leaving copy in the set while its broker serves, so the
  new leader's fence reaches a majority that holds the record. A set left above
  its factor that way, or by lowering the factor, is trimmed back: placement
  fences the leader as for a move, and once it reports drained drops a
  follower whose leaving leaves the rest holding its log. A drain in a
  three-broker cluster then still finishes.
- Cache and consumer-group calls in `ClusterClient` now follow `ReconnectPolicy` like publishes do (#1565). The attempt limit, backoff and deadline bound the whole call, re-routes included, in every binding. A write is sent again only after a refusal that says nothing was applied. The `retry.deadline_bounds_an_operation` scenario now also covers a group call.
- A second failover soon after the first no longer leaves the shard closed
  (#1574). A leader promoted by a failover that dies before it has reached a
  follower left that follower named by no storage identity, so the next
  promoted leader could not count its fence answer and waited for good when it
  needed it for a majority. A report now carries, for each follower its leader
  has not reached, the identity the leader's own promotion named it by, and
  the next failover names the follower by that. A Postgres control plane runs
  migration `0037` on start; under Raft the field waits for metadata level 20.
- A revoked token now reaches C and C# callers as an auth failure
  (`FELIX_STATUS_AUTH`) instead of a generic error (#1592), matching the Python
  and TypeScript bindings.
- A `stale_claim` refusal is no longer retried by the cluster client, and every
  client reports its retry class as `fatal`, so a consumer loop that logs it
  does not stall for the backoff (#1596). A publish written before the
  connection dropped, whose acknowledgement never arrived, now surfaces as an
  unknown outcome (`AckLost` in Rust, `OutcomeUnknownError` in Python and
  TypeScript, `FELIX_STATUS_OUTCOME_UNKNOWN` in C and C#) instead of a
  connection error. The wire format is unchanged.
- The development stack no longer logs a "shard has no eligible leader" warning
  every five seconds for every shard (#1601). While no node is
  registered, as with a broker run without `FELIX_NODE_ID`, the control plane
  reports it at debug; it still warns when nodes exist but none can take a shard.
- Python: `close()` on a subscription or cache watch (blocking, async, and their sharded forms) returns while another thread or task is blocked reading it, and that reader then ends. A read `timeout` or group `wait` of `inf` or `nan` raises `ValueError` instead of panicking. Cache watches in Python and TypeScript gain `resume_from` and `moves`; the `offset_for_time` conformance scenarios are checked against record timestamps.
- An RF 2 replacement on a `Quorum` stream no longer seats its newcomer while a
  record may be on the leader alone (#1616). Up to the seat, a record could be
  acknowledged on the leader and the leaving copy after the report placement
  read, and the new set held it only on the leader. Placement now fences the
  leader before any seat that leaves an even set and seats the newcomer once
  the drained leader's report shows it holding the whole log, with the same
  short pause in writes as a leader move. Restores that replace a lost copy in
  an RF 2 set do the same.
- Giving up a follower replacement on a durable `Quorum` stream or `Quorum`
  cache no longer risks an acknowledged record (#1628). When dropping the copy
  being added leaves an even set, an RF 2 set being the common case, a record
  could have been acknowledged on the leader and that copy alone, and the set
  left would hold it on the leader only. Placement now fences the leader first
  and drops the copy only once the drained leader's report shows the leader
  and the followers holding its whole log as a majority of the set left. This
  covers a timeout, a stalled restore, a newcomer that halts or goes down, a
  drain that is cancelled or a lost copy that returns, and an operator's
  cancel. Until that report arrives
  the copy stays, and writes pause for one fence as they do for a move.
- A cluster client's cache watch no longer ends when the broker serving it dies. It is reopened on
  whichever broker owns its shard now, from the offset after the last change it delivered, under the
  client's `ReconnectPolicy`, and the Python, TypeScript, C# and C watches get the same. If no broker
  takes it in time, `recv` returns `None` and `ClusterCacheWatch::error` says why. A bare
  `CacheWatch` reports a broken connection through the new `lost()` (GetFelix/felixd#68).
- A retained cluster cache watch that moves or loses its broker during its state phase is reopened
  retained, so its state phase starts over on the new owner instead of ending with values missing.
  A sharded retained watch no longer sends `StateComplete` before that shard's state has all
  arrived. Values already handed out may arrive again inside the restarted state phase;
  `ClusterCacheWatch::in_state_phase` says when it is over.
- `ShardedCacheWatchItem::ShardClosed` now carries an `error` saying why the shard could not be
  followed. Cache watches expose their reconnect count and end cause in every binding: `reconnects`
  and `error` in Python and TypeScript (plus `CacheShardClosed.error` and `shardClosedError`),
  `felix_cache_watch_reconnects` and the closing read's message in C, and `Reconnects`, `Error` and
  `WatchItem.Error` in C#.
- A cluster client no longer keeps routing cache requests to a shard owner it cannot connect to. A
  failed connect drops the cached route, so the next request asks who owns the shard instead of
  waiting out a connect timeout on the dead broker every time (GetFelix/felixd#68).

### Documentation
- Added a "Coming from NATS" page to the docs, publish `/llms.txt` and `/llms-full.txt` from the docs build, and end each Getting Started page with a "Where next" section.
- New "Running in Production" guide: sizing a broker's memory, disk, CPU and network from the settings that bound them, choosing fsync mode, consistency, replication factor and zones for a durability need, and a hardening checklist.
- The observability page's p99 publish latency example no longer uses `_bucket`; Felix exports latencies as summaries, so it reads the `quantile` series.
- Added reference pages for every Prometheus metric, every client error code, retry class and detail reason, and every `felixctl` command and flag. Checks in CI fail when the code and a page disagree, and `task docs:felixctl` regenerates the felixctl page.
- The docs site has a [Release notes](https://docs.getfelix.dev/release-notes/) section: one page per released version, generated from this changelog when the site is built, and an [Upgrading to 0.7](https://docs.getfelix.dev/release-notes/upgrading-to-0-7/) page for the line in development.
- The Building Resilient Clients guide marks the reconnect deadline, and the attempt count outside Rust, as new in 0.7, and says how to bound a call on 0.6.2.
- Added "Building Resilient Clients", a cross-language guide to seeds, reconnection, token refresh, retry classes, unknown outcomes, resuming, slow consumers, consumer groups and shutdown. Its Rust, Python, TypeScript, C# and C examples are compiled by the same checks as the client pages.
- A new [Terminology](https://docs.getfelix.dev/reference/terminology/) page explains the words used across the docs, code and tools, including the ones that mean different things in different places.
- The semantics pages no longer say a stream's `retention` field is ignored. It applies, and the broker-wide `FELIX_DURABLE_RETENTION_*` settings fill any bound it leaves unset.
- The tutorials work with the released 0.6.2 clients and with Podman: every container command has a Podman form, each language gets its own file per tutorial with the command to run it, every tutorial has a "Run it" section, setup writes the settings to a file every terminal sources, and the C programs build against the release archive.
- A Tutorials section in the docs site: building a durable stream, a work queue, a lease with a cache watch, and a small order pipeline, with code in Rust, Python, TypeScript, C# and C. The examples are compiled by the same checks as the client pages.

## [0.6.2] - 2026-10-25

0.6.2 is the last 0.6 release. Every client now takes a token provider with one
contract (Rust, C, Python, TypeScript and C#), and the conformance catalogue
requires its `token.*` scenarios. The C# SDK, `Felix.Client`, is a complete binding of the
C ABI and ships as a NuGet package carrying the native library for six
platforms; this is its first NuGet release. A token provider failure is now a
final, typed `AuthError` instead of a retried string match. Replication fixes: a
pass waiting on a majority is no longer cut short (#1532), and a publish no
longer stalls until its quorum timeout when a follower's answer arrives behind
new records (#1545). `ClusterClient` re-routes
conditional publishes, commits and state reads after `not_leader` (#1530).
Docs examples are compiled in CI, and coverage counts the C harness.

### Added
- The C ABI (`crates/sdk/felix-capi`) runs caches, counters and cache watches (#1493): `felix_client_cache_put`,
  `_get`, `_get_versioned`, `_delete`, `_put_if` and `_delete_if`, `felix_client_counter_add` and `_get`, and
  watches on a key or prefix of one shard (`felix_client_watch_cache`) or across every shard
  (`felix_client_watch_cache_sharded`), both optionally retained, read with `felix_cache_watch_next` and
  resumed from `felix_cache_watch_resume_offsets`.
- The C ABI (`crates/sdk/felix-capi`) runs atomic commits, conditional publishes and state reads (#1493):
  `felix_client_commit`, `_commit_on_shard`, `_commit_if` and `_commit_if_on_shard`, `felix_client_publish_if` and
  `_publish_if_on_shard`, and `felix_client_state_get` and `_state_get_on_shard`. A commit that does not hold exactly
  one event on one stream is refused at the call. A new status, `FELIX_STATUS_UNSUPPORTED`, reports a broker that
  does not serve commits.
- The C ABI test (`crates/sdk/felix-capi/tests/c/pubsub.c`) is now a conformance harness (#1493): it tags the
  `felix-conformance` catalogue scenarios it demonstrates, records a reason for each one it skips, and `run.sh fixture`
  merges the shared and static builds into a results document at `$FELIX_CONFORMANCE_RESULTS` that
  `felix-conformance verify` reads. CI reports the verdict without gating on it until the fault scenarios land.
- The C ABI gains `felix_client_endpoints` (#1493), which lists the brokers a client would try, seeds included, so a
  caller can see that one seed was enough to discover the cluster. The C conformance harness now covers the
  connection-fault scenarios and the broker-loss ones, and CI's C verdict gates.
- The C ABI (`crates/sdk/felix-capi`) runs consumer groups on a shard (#1493): `felix_client_group_poll`
  with a named consumer, visibility timeout and reclaim, the settles `_ack`, `_nack` (with a delay),
  `_extend`, `_dead_letter`, `_discard` and `_redrive`, and `_create`, `_seek`, `_describe`, `_delete`
  and `_dead_letters`. `felix_client_stream_shards` returns a stream's shard count so a caller can run
  one group per shard.
- The C ABI (`crates/sdk/felix-capi`) covers the rest of the Rust client surface (#1493): `felix_client_group_sharded`
  with `felix_sharded_group_poll` for a consumer group across every shard, the stream-wide
  `felix_client_group_create_stream`, `_seek_stream`, `_describe_stream` and `_delete_stream`, and
  `felix_client_connect_with` with `FelixConnectOptions` so a client can ask for each record's publisher and append time,
  read with `felix_event_publisher`, `felix_event_timestamp` and the new `FelixGroupRecord` fields. `FelixGroupRecord`
  grew four fields, which changes its layout; regenerate bindings from `felix.h`.
- The C ABI (`crates/sdk/felix-capi`) runs idempotent producers (#1493): `felix_client_idempotent_producer` makes a
  `FelixProducer`, and `felix_producer_publish` and `_publish_batches` send batches that land once however many times
  they are sent, `_abandon_in_doubt` gives up on a stream's batches in doubt, `_id` and `_id_for` read the producer
  id, and `_close` drains and stops it. A producer used after `_close` reports `FELIX_STATUS_CLOSED`.
- The C ABI (`crates/sdk/felix-capi`) publishes everything the Rust cluster client does apart from
  idempotent and conditional writes (#1493). `felix_client_publish` takes an optional routing key
  and a `FelixDelivery` (`FELIX_DELIVERY_AT_LEAST_ONCE` resends after a reconnect, keyed or not).
  `felix_client_publish_batch` sends a batch to one shard, unkeyed or by key,
  `felix_client_publish_on_shard` to a shard the caller names, and `felix_client_publish_records`
  takes a key per record and sends each shard its share. Batch payloads are passed end to end in
  one buffer with an array of lengths, and the callback gets a `FelixRecordResult` per record with
  its status and log offset.
- The C ABI (`crates/sdk/felix-capi`) subscribes to a named shard and to every shard of a stream
  (#1493). `felix_client_subscribe_sharded` and `felix_client_resubscribe_sharded` return a
  `FelixShardedSubscription` read with `felix_sharded_next`, which delivers records and
  lost, recovered, moved and stream-deleted notices per shard; `felix_sharded_positions` gives the
  offsets to resume from. `felix_client_offset_for_time` finds the offset for a time,
  `felix_subscription_close_reason` tells an ended stream from a deleted one, and
  `felix_subscription_start_offset` returns where a subscription began.
- The C ABI can refresh a token: `FelixConnectOptions` gained `token_fetch`, `token_user_data` and `token_release`, and a fetch completes its `FelixTokenReply` with `felix_token_reply_ok` or `felix_token_reply_err` from any thread. The connect `token` may be `NULL` when a fetch is set. `FelixConnectOptions` grew, so regenerate bindings from `felix.h`.
- C# SDK (`sdks/dotnet`): `Felix.Client` is a NuGet package that carries `libfelix` for Linux, macOS and Windows on
  x64 and arm64, so `dotnet add package Felix.Client` needs no separate native build; `FELIX_NATIVE_LIB` still
  overrides it. The release workflow builds the six libraries, packs them (failing if one is missing) and pushes
  the package when `PUBLISH_NUGET` is `true`, through nuget.org trusted publishing. CI installs the packed package
  into a throwaway app on each platform with `FELIX_NATIVE_LIB` unset.
- C# SDK, `Felix.Client` (`sdks/dotnet`): connect, publish (single and batch) and subscribe to a
  shard, bound to the C ABI over the Rust client. Targets net8.0 and net10.0 on Linux, macOS and
  Windows, each on x64 and arm64. The native libraries will ship in the NuGet package in a later
  release; until then, build `felix-capi` and set `FELIX_NATIVE_LIB`. Failures are typed `FelixException`s with the C ABI's retry classes, and
  cancellation tokens cancel the native call. A `dotnet` CI job builds and tests it natively on all
  six platform and architecture pairs and runs the fixture scenarios on Linux x64. It is not packaged or released yet.
- C# SDK (`sdks/dotnet`): consumer groups. `FelixClient.JoinGroup` gives a `FelixGroup` for one shard
  (poll with a named consumer, visibility and reclaim; ack, nack, extend, dead-letter, discard, redrive;
  create, seek, describe, delete), `OpenShardedGroupAsync` a `FelixShardedGroup` over every shard, and
  `GetShardCountAsync` and the `*StreamGroupAsync` calls run the group admin across a stream.
  `FelixClientOptions.Publishers` and `.Timestamps` ask brokers for each record's publisher and append
  time, set on `FelixEvent` and `GroupRecord`. Tests tag conformance scenarios with `[Scenario]` and
  write the `FELIX_CONFORMANCE_RESULTS` document; CI runs the verdict for C# without blocking on it.
- C# SDK (`sdks/dotnet`): caches, counters and cache watches. `FelixClient.Cache` gives a `FelixCache` with
  put (with a TTL), get, versioned get, delete, `PutIfAbsentAsync`, `PutIfVersionAsync`, `DeleteIfVersionAsync`
  and counter add and get. `WatchKeyAsync`, `WatchPrefixAsync` and `WatchShardedAsync` open a
  `FelixCacheWatch`, an `IAsyncEnumerable<WatchItem>` that surfaces lag, shard moves and
  state-complete as items, with `RetainedCount`, `fromOffset` and `ResumeOffsets()` for resuming.
  Fixture tests tag the cache, counter and watch conformance scenarios.
- C# SDK (`sdks/dotnet`): atomic commits, conditional publishes and idempotent producers.
  `FelixClient.CommitAsync` writes an event and state changes (`CommitOp.Publish`, `Enqueue`, `Put`,
  `Delete`) as one record, `CommitIfAsync` and `PublishIfAsync` write only at an expected offset and
  answer a refusal as `ConditionalWrite` with the tail, and `GetStateAsync` reads a key's value, version
  and as-of offset; each takes `shard:` to name a shard. `CreateProducerAsync` returns a `FelixProducer`
  whose `PublishAsync`, `PublishBatchAsync` and `PublishBatchesAsync` cannot land twice, with
  `AbandonInDoubtAsync`, `GetId`, `CloseAsync(timeout)` and `DisposeAsync` (a graceful close) or
  `Dispose` (frees without waiting). Fixture tests tag the commit, conditional-publish and
  named-shard commit conformance scenarios.
- C# SDK (`sdks/dotnet`): parity with the C ABI, except the token provider. `SubscribeShardedAsync`
  and `ResubscribeShardedAsync` open every shard as a `FelixShardedSubscription` that reports
  records and shard changes (`ShardItem`) and gives `Positions()` to resume from; `PublishOnShardAsync`,
  `PublishRecordsAsync` (a `PublishResult` per record), `OffsetForTimeAsync` and `GetEndpointsAsync`
  bind the remaining exports. `scripts/check_csharp_bindings.py` fails CI when an export of
  `felix.h` is unbound and not allowlisted with a reason, and the C# conformance verdict now blocks.
- C# SDK (`sdks/dotnet`): `FelixClientOptions.TokenProvider`, a `Func<CancellationToken, ValueTask<string>>`
  over the C ABI's token fetch callback, so a client outlives its first token. `Token` becomes optional
  when a provider is set. The library keeps the timing (lazy, refresh at two thirds of a token's life, one
  retry after a refusal, one call at a time, a 30 s wait); the provider's `CancellationToken` fires after
  30 s and on dispose, and its exception message reaches the caller's `FelixException` (`Auth`). The SDK
  now binds every export of `felix.h`.
- A Python `AsyncClient` `token_provider` is cancelled as an asyncio task when its call passes the 30 second fetch timeout and when the client goes away; the cancellation counts as a failed fetch. A blocking `Client` provider cannot be cancelled, so it is joined: the next operation waits on the outstanding call instead of starting another.
- The Python client takes `token_provider=` on `Client`, `AsyncClient.connect` and `with_identity`: a function (or, for `AsyncClient`, an `async def`) that returns a fresh Felix token. It wraps the Rust client's `RefreshingToken`, so the client refreshes at two thirds of a token's life, keeps a still-valid token when a fetch fails, retries a refused token once, and never runs two fetches at once. `token` is optional when a provider is set.
- The client fixture mints tokens with a chosen life (`POST <control_url>/tokens`, optionally forged), and the catalogue
  has seven optional `token.*` scenarios (lazy, single flight, refused retry once, keep a valid token on failure, expiry
  refresh, failure message, timeout joins), tested in Rust, C, Python and TypeScript.
- The TypeScript client takes a `tokenProvider` in `Client.connect` and `withIdentity`: a function
  `(signal: AbortSignal) => string | Promise<string>`. The signal aborts at the 30 s fetch timeout and
  once the last handle using the token is released (the client, its `withIdentity` clients, open
  subscriptions); a provider that ignores it is joined, not called again. The client calls it lazily, one call at a time, when
  a stream authenticates without a valid token, and keeps a still-valid token if a fetch fails. It
  is the Rust `RefreshingToken` underneath, and `token` is now optional when a provider is set.
  Breaking: `Client.connect(addrs, tenantId, { token, tokenProvider, serverName, caFile, offerAlpn })`
  and `client.withIdentity(tenantId, { token, tokenProvider })` now take an options object in place
  of the positional `token`, `serverName`, `caFile` and `offerAlpn`. An unknown option or an extra
  positional argument throws a `TypeError`.

### Changed
- The C ABI (`crates/sdk/felix-capi`) is asynchronous (#1493). `felix_client_connect`,
  `felix_client_publish`, `felix_client_subscribe` and `felix_subscription_next` (which replaces
  `felix_subscription_next_event`) return at once and report their result to a callback, exactly
  once, with the failure's message passed to the callback instead of the per-thread last error.
  Each takes an optional `FelixCancelToken`; a cancelled call, or one pending when its handle is
  freed, completes with the new `FELIX_STATUS_CANCELLED`, and a publish that may already have
  been sent with `FELIX_STATUS_OUTCOME_UNKNOWN`. The blocking forms are gone. A subscription
  allows one pending read at a time.
- `felix_client_publish` in the C ABI takes `key`, `key_len` and `delivery` after the payload
  (#1493). Pass `NULL, 0, FELIX_DELIVERY_AT_MOST_ONCE` for the previous behaviour.
- `felix_client_subscribe` in the C ABI takes a `shard` before `start` (#1493). Pass `0` for the
  previous behaviour.
- A refusal of `publish_if`, `commit`, `state_get` and the other requests that share the group round trip now names the operation (`publish_if refused: ...`) instead of reading `group request refused` (#1531).
- The quorum-timeout warning and the shard status now show live pass state (#1545): the pass under way and how long it has run, each unanswered exchange with the offset and time it went out, the driver's current scan against the shard's last finished scan, passes since the mark last moved, and what last woke the shard. Followers still busy from earlier passes are listed as busy.
- `RefreshingToken` treats a fetch that takes longer than `FETCH_TIMEOUT` (30 s) as failed, so it keeps a still-valid token instead of waiting on the provider forever.
- The seven `token.*` conformance scenarios are required. C# now tests them against the fixture with short-lived tokens, so every client passes them.
- The release workflow now sends a `felix-release` dispatch to the companion repos listed in `.github/companions.txt`, so each can open a bump PR.

### Fixed
- A token every broker refuses at connect is now an auth error rather than "no broker answered", and the connect timeout no longer includes the token provider's fetch, which is cut off at 30 s whatever the provider. A token refused mid-handshake is refetched within the connect timeout.
- `ClusterClient::publish_if`, `commit` and `state_get` (and their `_on_shard` and `commit_if` forms) now ask again after a coded `not_leader`, with the client's reconnect backoff and attempt bound, as a plain publish does (#1530). A `not_leader` is refused before anything is applied, so the retry cannot write twice; other refusals, including `leadership_lost` and `quorum_timeout`, are still returned as they came. The broker answers these requests with the typed `NotLeader` redirect when leadership moves between its routing check and the write.
- A replication pass waiting on a majority is no longer cut short by the tick, a route change or another shard's append, which made the next pass ask the same followers again and could push a quorum publish past its timeout on a slow link. Only this shard's new records or a busy follower's answer end the wait.
- A publish no longer waits for its quorum timeout when both followers were still answering an earlier pass as a record landed (#1545): an answer from a follower behind the tail the last pass read, checked or not, now starts the pass that ships the record. A follower whose read or bootstrap offer fails is marked stalled, so it cannot start pass after pass.
- A token provider failure is final for the operation that asked (#1533). A subscribe open used to retry it up to five times, calling the provider each time (a rotation of the refresh token per call, or five 30 s waits for a hung one), depending on the message text. It now fails once with the new `felix_client::AuthError`, carrying the provider's message, and a hung provider fails the open at the 30 s fetch limit instead of the 10 s open timer. A broker's credential refusal is an `AuthError` too. The Python, TypeScript and C bindings classify auth failures by this type; the substring checks for "token" and "forbidden" are gone, so an untyped error that merely mentions a token is no longer reported as auth.
- An empty or whitespace-only token from a token provider now fails the fetch with an `AuthError` of kind `Token` ("the token provider returned an empty token"), instead of being held and presented to the broker. A still-valid held token is kept, as for any provider failure (#1554).
- The macOS release build of `libfelix.dylib` loads again: rustc's post-link `strip` left the library's LINKEDIT string pool misaligned and dyld rejected it. `felix-capi` now skips that pass, and CI loads the release library on every platform.

### Documentation
- New C client page in the docs site: building and linking `libfelix`, the callback model, each feature area, the status codes, and what the C ABI does not cover yet. The C ABI lines in the client overview, FAQ and status table now match the code.
- The client pages say where a token comes from and how each client handles expiry. Choosing a Client now has a "Getting a token" section covering token exchange, development tokens, refresh, and what an expired token does to an open connection.
- The v0.6.0 performance page now says that the two largest Felix-vs-NATS ratios (14.8x and 9.5x) are partly publisher window differences, not yet measured apart, and points at the matched-window rerun (#1507).
- The old "Real-Network Performance (Azure)" page is retired. Its address redirects to the v0.6.0 performance page, and the two use-case claims that rested on it now describe the mechanism without numbers.

## [0.6.1] - 2026-10-24

0.6.1 fixes a stall in `Quorum` publishes. A fresh 0.6.0 cluster finalizes
`majority_ack`, and under load a `Quorum` stream on three or more brokers could
then stall for up to the replication tick (2 s by default) before its publishes
were acknowledged (#1479). Upgrading is recommended for anyone running `Quorum`
on three or more brokers. The release also closes a placement race when a
stream's consistency changes (#1253), makes a forward refuse a stream recreated
under the same name (#1324), and brings back the small-batch fire-and-forget
throughput that 0.6.0 listed as a known issue (#1469).

**Upgrading.**

- Under a Raft control plane, the consistency-change fence (#1253) takes effect
  once every member runs 0.6.1 (metadata level 19). Until then a change of
  consistency fences nothing, as in 0.6.0.
- A Postgres control plane runs migration `0036` on start.
- The forward incarnation check (#1324) applies between brokers that both run
  0.6.1, which offer the `FORWARD_INCARNATION` peer capability. A forward to a
  0.6.0 broker is sent as before and checked by generation alone.

### Added
- A write can name its shard instead of hashing a key (#1465). `publish`, `publish_batch`,
  `publish_idempotent`, `publish_if`, `commit` and `state_get` take an optional `shard`,
  negotiated as `FEATURE_EXPLICIT_SHARD` (bit `0x8` of the extended feature word). A shard the
  stream does not have is refused with `invalid_request` and nothing is written. The Rust client
  adds `publish_on_shard` and `publish_batch_on_shard` (`Publisher`, `ClusterClient`), and
  `commit_on_shard`, `commit_if_on_shard`, `publish_if_on_shard` and `state_get_on_shard`
  (`Client`, `ClusterClient`). `ClusterClient` sends each to the named shard's owner or leader.
  They fail without sending against a broker that did not advertise the bit. Caches and counters
  take no shard.
- Metrics for what a `Quorum` acknowledgement waits on (#1479):
  `felix_broker_publish_quorum_wait_seconds`, how long a publish waited for its
  majority, and `felix_storage_replica_state_writes_total` with
  `felix_storage_replica_state_write_duration_seconds`, the replica-state writes
  a follower makes for commit offsets.

### Fixed
- Changing a stream's consistency or durability now fences placement passes
  that read the stream before the change (#1253). A pass that read a `Quorum`
  stream could otherwise replace its leader on its followers' word after the
  stream became `Leader` and the leader was serving on its lease, leaving two
  brokers serving. Postgres gets migration 0036; under Raft it applies once
  every member is at metadata level 19.
- A forwarded publish or cache op now names the incarnation of the stream or
  cache its route was for, and the owner refuses one for another incarnation
  (#1324). Before, a forward routed by a deleted stream's assignment could land
  in a stream recreated at the same generation, which a control-plane restore
  makes possible. Sent only to brokers that offer `FORWARD_INCARNATION`.
- A leader that crashed under `Periodic` or `None` no longer answers its
  successor's fence just because the routes now show a set of two (#1336). The
  set can shrink from three to two under the same leader, and a record the
  three acknowledged may be on neither copy. It answers only when the
  generation it led had those same two copies and its own last record is from
  that generation.
- A subscribe from `latest` on a durable stream whose log ends in generation-start
  records now reports `start_offset` and `live_offset` just past the last event,
  not at the raw tail (#1475). Those records are never delivered, so a client that
  read history up to `live_offset - 1` after joining at `latest` waited forever,
  which on a 0.6.0 cluster is any Quorum shard with no write since its leader
  started. A client that negotiated `FLAG_EVENT_BATCH_SKIPPED` counts no drop at
  the join. A client with offsets but without it now reads one false drop per
  trailing generation start at a `latest` join, as it already did mid-stream.
  Count drops before the first event as `offset - start_offset - skipped_before`:
  `start_offset` can be 0.
- A `Quorum` stream on three or more brokers no longer stalls for up to the
  replication tick (2 s by default) under load (#1479). A follower's answer that
  arrived after the pass that asked for it moved no cursor, so no pass counted
  it, and with every publisher waiting on the mark nothing else started one.
  Such an answer now starts a pass, and a pass waiting for a majority counts a
  busy follower's answer itself instead of only giving up on it. The stall was
  most visible once `majority_ack` is finalized: 256 B durable publishes at 64
  in flight fell 38% with a p999 of 1.86 s.

### Performance
- A replicated durable shard no longer writes its replica state on the
  acknowledgement path under `fsync_mode = on_commit` (#1456). The commit offset
  is written behind, and one write in flight carries every advance made while it
  runs, so a `Quorum` ack costs one data fsync per replica instead of about
  three. After a crash the commit offset can read back one write behind; the
  accepted generation is still on disk before a fence is answered.
- Fire-and-forget publishes of small batches under `pub_ingress_wait` are back to the throughput the
  0.6.0 performance runs measured (#1469). A control stream now parks at most 16 unacked publishes while it
  waits for queue room; past that it waits inline. With the acked cap of 1024, a busy broker's
  streams parked until the process-wide byte budget ran out, and every publish then waited on
  that budget: 256 B batch-64 fire-and-forget lost 13%.
  The trade-off: a fire-and-forget stream to one full shard stops reading after 16 frames
  instead of after the byte budget runs out, and with the default stream window it can then
  hold the connection's flow-control credit and stall the connection's other streams.

## [0.6.0] - 2026-10-23

0.6.0, the build the release performance runs measured. The previews below
describe most of the series; this section lists what changed since
0.6.0-preview.9. A durable stream now acknowledges a publish only after it
commits, a new cluster finalizes its fleet features at its first broker
registration, `ClusterClient` publishes batches straight to each shard's
leader, and brokers forwarding `Quorum` publishes to each other no longer
deadlock their replication. The publish ingress path got a deeper default
queue, one wake per freed slot, and waits that no longer stop a control stream
from reading.

**Upgrade notes.**

- Acked publishes on durable streams now wait for the commit and cost a write's
  latency. `FELIX_ACK_ON_COMMIT=0` restores acknowledging on queue.
- `FELIX_BROKER_PUB_QUEUE_DEPTH` defaults to 512 (was 64) and
  `FELIX_PUB_SHARD_STREAMS` to 4 (was 16).
- A Postgres control plane runs migration `0035` on start. Under Raft, the
  recreated-stream fix needs every member at metadata level 17 and the record
  of deleted names needs level 18.
- Creating a stream or cache under a deleted name returns 409 until
  `stream_incarnations` (or `cache_incarnations`) is finalized.
- On a new cluster, start every broker with the same `FELIX_QUORUM_READS` and
  `FELIX_INTERNAL_FENCE`.

**Known issues.**

- With `pub_ingress_wait` on, fire-and-forget batches of 256 B messages run about
  13% slower than on the build the performance runs measured (#1469). Larger
  messages and acked publishes measured the same as that build. Fixed in 0.6.1.

### Security
- Updated `rustls-webpki` to 0.103.16 and `webpki-roots` and `webpki-root-certs` to 1.0.10 for RUSTSEC-2026-0382 and
  RUSTSEC-2026-0383, in the workspace and every out-of-workspace lockfile.

### Added
- `ClusterClient::offset_for_time` looks up the offset for a time on one shard of a durable stream, asking whichever broker leads the shard and following `NotLeader` redirects, as `ClusterClient::read` does.
- `ClusterClient` publishes batches owner-direct: `publish_batch`, `publish_batch_keyed`, and
  `publish_records`/`publish_records_at_least_once`, which split records by shard and send each
  shard's ordered batch to its leader, reporting failures per shard in a `BatchReport`. Before, only
  single records were leader-direct, so batched publishing on a cluster was forwarded by a
  non-leader. `felix-loadgen ingest --cluster` uses it, and a loadgen publisher now survives a
  broker loss and reports `reconnects`, `failed_sends` and per-shard acked counts.
- `ClusterClient` now looks up shard leaders from the cluster (`FEATURE_SHARD_OWNERS`) on a stream's
  first publish, every few seconds, and after a publish finds one wrong, so the first batch and
  publishes that ask for no ack go leader-direct. Before, a leader was learned only from the ack of
  a forwarded batch, so fire-and-forget publishing was forwarded for as long as it ran. A cached
  leader learned under no stream width is no longer trusted for a keyed publish.

### Changed
- Behaviour change: a durable stream now acknowledges a publish after it commits by default
  (#1421). Before, the broker answered when the publish was queued, so a broker crash or a lapsed
  lease could lose a record the client had been told was stored. Committed means written to the
  stream's log under `FELIX_DURABLE_FSYNC_MODE`: with the default `periodic` mode the bytes are in
  the log file (they survive a broker crash, and a machine crash can lose the last 250 ms), and
  `on_commit` flushes to the device first. In-memory streams still answer when the publish is
  queued. Acks now carry their offset on durable streams, and acked publishes cost a write's
  latency. `FELIX_ACK_ON_COMMIT=0` (or `ack_on_commit: false`) restores the old behaviour for every
  stream; `FELIX_ACK_ON_COMMIT=1` makes in-memory streams wait too. The wire is unchanged, so a
  client that predates commit-ack negotiation works as before.
- `FELIX_ACK_ON_COMMIT` now reads `1/true/yes/on` and `0/false/no/off` (trimmed, any case). Any other
  value keeps the default and logs a warning instead of turning commit acks off. A stream with more
  than 1024 answers owed now refuses an acked publish before queueing it, so a retry cannot write
  it twice.
- The control plane refuses with 409 to create a stream or cache under a name that was deleted on
  the cluster until `stream_incarnations` (or `cache_incarnations`) is finalized, and the message
  says to finalize first (#1447). Without an incarnation, a stream created again opened the
  deleted stream's logs on every broker, so a recreated `Quorum` stream's followers held old
  committed records that the new leader's writes disagreed with, and they halted as diverged.
  Every store records deleted names (Postgres migration 0035; on Raft once every member is at
  metadata level 18), and they are part of the exported state.
- A new cluster finalizes `stream_incarnations` and `cache_incarnations` at its first broker
  registration, so a stream or cache deleted and created again there always starts empty on every
  broker (#1447). The control plane treats a cluster as new when no stream or cache was ever
  created and no broker has registered twice, and finalizes through the same checks as an
  operator's finalize, so a broker without the features keeps them off or is refused afterwards.
  A cluster upgraded from an older release still waits for the operator to finalize.
- The one-command `compose.yaml` stack now runs its broker with `FELIX_DURABLE_STORAGE_DIR`, so
  `orders` is a durable stream, consumer groups work, and cache watches work. It also creates the
  caches `config` and `stats`, and its development tokens can use caches, counters and groups.
  CI exercises these commands through the stack.
- A new cluster finalizes every fleet feature its brokers report at its first
  broker registration, not only the incarnations: `generation_start`,
  `majority_ack`, `lease_free_reads`, `fenced_caches`, `jump_hash_routing`,
  `atomic_commit`, `group_cursor_dependencies`, `stream_incarnations` and
  `cache_incarnations`, in that order. A fresh RF=3 cluster used to acknowledge
  `Quorum` writes on the control plane's replica report until an operator
  finalized `majority_ack`; it now acknowledges on its followers from the
  first stream. `publisher_principal` stays an operator step, since it grows
  every record by its publisher's id. Each finalize goes through the
  operator's checks, so a feature some broker does not report stays off with
  the features that need it, and under the Raft backend nothing is finalized
  until every member runs this release; a finalize held back that way is
  retried in the background for up to ten minutes. Start every broker with the same
  `FELIX_QUORUM_READS` and `FELIX_INTERNAL_FENCE`: a broker that lacks a
  feature the first one finalized is refused, and the refusal now names
  `FELIX_INTERNAL_FENCE` as well as `FELIX_QUORUM_READS`. An upgraded cluster
  still waits for the operator.

### Fixed
- Placement now spreads each stream's and cache's leaders evenly across brokers, not only the
  cluster-wide total (#1429). A 12-shard stream on three brokers could be placed 0/0/12 beside
  other streams that already filled two brokers to their share, and rebalancing left it at 1/1/10
  because the totals were even, so the stream's writes ran on one broker. New shards now go to
  the broker leading fewest of their stream first, a broker leading two or more of a stream's
  shards more than another hands one over, and a move for the cluster-wide balance never makes a
  stream's spread wider. The totals are now evened to within one, where before a broker was only
  moved off when it led more than its rounded-up share. Existing clusters even out after the upgrade, one move at a time under
  the usual move limits.
- `finish()` and broker connects no longer hang a client forever when a broker stalls (#1433).
  `Publisher::finish` and `ClusterClient::finish` give up after `finish_timeout`
  (`FELIX_FINISH_TIMEOUT_MS`, default 60 s) and abort the streams, and each connect, including a
  cluster reconnect, fails after `connect_timeout` (`FELIX_CONNECT_TIMEOUT_MS`, default 10 s).
  A cluster reconnect now dials outside the client lock and within three times `connect_timeout`,
  `ClusterClient::finish` finishes brokers concurrently, and the topology, shard-count and subscribe
  exchanges give up after `connect_timeout`.
- A fenced shard move whose leader is live but never reports drained no longer holds the shard
  without writes forever (#1434). After `FELIX_SHARD_FENCE_TIMEOUT_MS` (two minutes by default,
  `shard_fence_timeout_ms` in the config file) placement gives the move up the way an operator's
  cancel does: the leader serves again at a new generation, holding every write it accepted, and
  the move counts in `felix_shard_moves_timed_out_total`. The shard's next move waits the
  timeout, doubling with each give-up in a row up to an hour, so a leader that cannot drain does
  not cut its shard's writes every few minutes; repeated give-ups log a warning. `0` keeps the old
  behaviour.
- A stream deleted and created again under the same name without incarnations no longer leaves a
  zombie leader behind (#1435). The delete now puts an `unassigned` change for each shard on the
  shard change log, so a broker leading one lets it go. The recreated stream's shards start at the
  change seq instead of generation 0, because brokers keep an unincarnated stream's logs and the
  generations those logs accepted: a broker that had taken a shard by a move refused to lead or
  follow the new shard at generation 0. Under Raft both need every member at metadata level 17. A
  broker also takes a shard's first assignment over whatever it still holds, which covers control
  planes that don't record the unassignments yet.
- Brokers forwarding durable `Quorum` publishes to each other no longer deadlock their
  replication (#1458). Replication shared peer streams with forwarded publishes, and a peer
  answered each stream one request at a time, so a forward waiting on its quorum held up the
  replication that quorum needed until every wait timed out. Replication now has its own peer
  streams and in-flight allowance, and a broker answers forwarded publishes and cache operations
  as they finish rather than in arrival order. Both ends are fixed independently, so a mixed
  cluster improves as soon as either side of a link is upgraded.
- A forwarded publish now waits `FELIX_PUBLISH_QUORUM_TIMEOUT_MS` + 1 s for the owner's answer
  (was `FELIX_INTERNAL_REQUEST_TIMEOUT_MS`, 5 s), so a slow commit returns the owner's result
  instead of an indeterminate one. The publish ack wait floor rises to match: the larger of
  `FELIX_ACK_WAIT_TIMEOUT_MS` and `FELIX_PUBLISH_QUORUM_TIMEOUT_MS` + 1.5 s (6.5 s by default).
- A peer stream whose requests stopped being answered no longer stays wedged for the life of
  the connection (#1458). A requester replaces a stream after two timeouts in a row
  (`felix_broker_peer_lanes_replaced_total`) and offers the new `LANE_RENEWAL` capability, and to
  such a requester a broker drops a stream once a request on it has run past
  `FELIX_INTERNAL_REQUEST_TIMEOUT_MS`. Streams from an older requester are never dropped. After a forwarding storm, peer requests and
  quorum waits on an affected link kept timing out for more than ten minutes with no load.
- A broker serves at most `FELIX_INTERNAL_MAX_SERVED_FORWARDS` (4096) forwarded publishes and
  cache operations at once, and 256 per peer stream; past that a forward is refused as
  `Overload`, which nothing applied and the forwarder may retry (#1458).
- `cargo bench --workspace --no-run` builds again: the broker's unit tests that
  slow the fsync now get `felix-storage`'s `fault-injection` feature in a
  release build too.

### Performance
- Per-tenant publish counters and the subscriber-queue metrics are resolved once and reused
  instead of looked up in the metrics registry on every publish (#1406). On a broker publishing
  small batches this removed about 3% of CPU spent hashing and registering metric keys.
  `felix_broker_ingress_queue_depth` is now refreshed when the depth has moved by 16 or more
  since the last refresh and when it reaches zero, so while jobs are queued it can differ from
  the true depth by up to 15; an emptied queue reads zero.
- A freed publish-queue slot now admits one waiting publisher, in arrival order, instead of waking
  every publisher blocked on a full queue (#1406). With `pub_ingress_wait` on and thousands of
  publishes in flight, each pop used to wake all of them to contend for one slot.
- The default `FELIX_BROKER_PUB_QUEUE_DEPTH` is now 512 (was 64), so the publish queue holds
  2048 jobs with the default executors instead of 256 (#1406). With many pipelining publishers the
  queue filled first, and a full queue stops the publishing connection from being read. With 64
  publisher connections and spread keys, 256 B unbatched acked publishes went from 95 to 163 MB/s
  (p50 12.6 to 7.5 ms), and 4 KiB batch-64 p99 fell from about 460-600 ms to about 360-380 ms;
  throughput at large batches is unchanged (about 4.7 GB/s). Set the variable to go back to a
  shallower queue.
- `FELIX_PUB_SHARD_STREAMS` (`publish_shard_streams`) now defaults to 4 instead of 16 (#1406). With
  keys spread over 48 shards, 256 B acked publishes measured about 125 MB/s at 4 and about 97 MB/s
  at 16. Behaviour change: only the first four shards a client publishes to on a broker (first come,
  across all streams) get a dedicated stream; later shards use the shared pool, where a stalled
  shard can hold up the other pooled shards. Raise the variable to the total number of shards the
  client publishes to on a broker for full isolation.
- A publish that finds the broker's publish queue full no longer stops its
  control stream from reading (#1416). Under `FELIX_PUB_INGRESS_WAIT=1`, and for
  acked publishes under `ack_on_commit`, the publish waits in line off the read
  loop, so publishes behind it to shards with room still go through. A stream
  stops reading only once it has 1024 publishes waiting or its byte budget is
  spent. Order per shard, the queue's first-come admission and the wait timeout
  are unchanged.
- The load generator's `ingest` scenario now stops issuing at the deadline, waits for outstanding
  acks, and calls `finish()` on every publisher instead of dropping the connections. Publishes
  still queued at the broker used to be cancelled, so published bytes exceeded accepted bytes by a
  few batches per connection. The drain is reported as `finish_ms` in `LOADGEN_JSON` (with
  `finish_failed`) and is excluded from `duration_s` and the throughput figures. Acked runs no
  longer remove in-flight sends from `published` at the deadline; only sends still unanswered
  after the 60 s drain bound count as `cut_off_records`.

## [0.6.0-preview.9] - 2026-10-17

The ninth preview of 0.6.0, mostly about what a crash does to a broker's
storage identity. A process crash keeps the storage id and only a machine crash
rotates it, a volume restored from before the node's last registration rotates
it, a wiped node can no longer vote for a deposed leader, and a fence counts an
answer only from the copy the failover's report named. `docker compose up` now
starts a local stack, and the control plane no longer serves a Swagger UI.

**Upgrade notes.**

- A Raft control plane writes a fence answer's storage identity only once every
  member is at metadata level 16. Upgrade every member first.
- A Postgres control plane runs migration `0034` on start.
- A broker now writes `<data dir>/registration` and, after a start under a
  relaxed fsync mode, `run-state` version 2. A downgrade after a crash rotates
  the storage id.
- `/docs` (Swagger UI) on the control plane is gone; use `/v1/openapi.json`.

### Added
- `compose.yaml` at the repository root runs a control plane, a broker and
  development credentials from the released images, so `docker compose up` (or
  `podman compose up`) is enough to publish and subscribe with `felixctl`
  (#1345). The credentials are dev-only and every port is bound to loopback. CI
  does a round trip through the stack on every change.

### Changed
- On Linux, under `periodic` or `none` fsync, a broker whose process crashed (`SIGKILL`,
  an OOM kill, a panic) keeps its storage id, so its followers' copies and
  its own leadership survive the restart without a re-copy (#1367). Only a
  machine crash rotates it: `run-state` now records the machine's boot id
  (`/proc/sys/kernel/random/boot_id`), and a start in a different boot, or where either boot is unknown,
  takes a new id as before. Keeping the id first calls `syncfs` on every
  filesystem under the data directory and rotates if that fails. macOS and
  other platforms still rotate after every relaxed crash. A failed fsync forgets the boot, so a crash after one still
  rotates. A VM or container memory-snapshot restore keeps the boot id; use
  `on_commit` or delete `storage-id` for those workflows. A clean stop is written in the layout older releases
  read, so a downgrade after one keeps the id.
- A release now asks getfelix.dev to show it as soon as it is published, through a
  `release-published` dispatch that needs the new `SITE_DISPATCH_TOKEN` secret.

### Removed
- The control plane no longer serves a Swagger UI at `/docs`. `/v1/openapi.json` is unchanged; point any OpenAPI viewer at it (docs: Viewing the API document). This removes the `zip` build dependency behind RUSTSEC-2026-0367 and RUSTSEC-2026-0368 and the Swagger UI download at build time.

### Fixed
- A replica holding no fence promise on disk, such as one on a wiped data
  directory, no longer answers a fence for a shard its routing view does not have
  yet, or a leader other than the one the view names at that generation (#1267).
  A wipe took the promises it had given, so a deposed leader could count it toward
  a majority its successor had already fenced, and acknowledge a write the
  successor never held. A new shard's first fence may now wait for a follower's
  assignment watch.
- A broker whose data directory was restored from a volume snapshot or copied in
  no longer keeps its storage id when the node has registered since the copy
  was taken, under any fsync mode (#1334). The broker records each
  registration's node incarnation in `<data dir>/registration`, and a cluster
  member asks the control plane for its current incarnation before any store
  opens: when the control plane is ahead, it writes a new storage id, so peers
  and placement stop counting the copy on positions it no longer holds. A
  cluster member with durable storage now waits for the control plane to
  answer before it opens storage. A copy taken during the node's current
  registration is not detected, so the backup runbook still deletes
  `storage-id` for one.
- A promoted leader's fence no longer counts a replica that came back under a
  new storage identity (#1335). Under `Periodic` or `None` fsync, a follower that
  crashed lost records it had already answered for. If the leader was then
  replaced, the fence could count that short copy toward its majority, and a
  record acknowledged on the old leader and that follower was lost. A failover's
  assignment now carries the storage identity the replica report named for each
  replica (`fence_storage_ids`). The fence counts an answer only when it comes
  over a connection whose handshake gave that identity. Any other answer still
  takes the promise, but counts for nothing, and the fence waits for a copy that
  can vouch for what it holds. Under Raft the field waits for metadata level 16.
  A member of the old set the report could not vouch for is named with an empty
  identity and does not count. A replica outside the old set, or one from a
  build that predates identities, counts as before. With the old leader
  gone for good and no majority that counts, the shard waits. The way out is
  to stop the promoted broker and run `felixctl placement abandon`. That keeps
  every copy in the new replica set and takes the furthest of them.
  Under `Periodic`, the default, this includes a leader and a follower whose
  machines go down together. The follower comes back under a new identity even
  when nothing was lost, so the shard no longer serves when it returns. It
  waits for the operator instead. A process killed on Linux keeps its identity
  in the same boot (#1367), so its answer still counts.

### Documentation
- The TLA+ model now checks wipes, follower crashes and leader crashes on the
  fenced, follower-acked path the broker ships, not only on the report-gated
  one (#1333). Three new configurations pass (`FelixShardFencedWipe`,
  `FelixShardFencedCrash`, `FelixShardFencedLeaderCrash`), and each has a twin
  that drops one fix and finds the lost record. `FelixShardFencedCrash` is the
  first passing check of a follower crash with a rotated storage identity.

## [0.6.0-preview.8] - 2026-10-16

The eighth preview of 0.6.0. A broker now has a storage identity that its node
registers, and placement counts a follower toward promotion only while the
identity its leader reported matches, so a follower that lost its disk is
never promoted on an old report. Streams get incarnations, and caches get them
too, so a stream or cache deleted and created again under the same name starts
empty on every broker; both are behind finalized features. A leader that
crashed under `FsyncMode::Periodic` or `None` no longer reopens its old
generation with a log that may be short of what it acknowledged (#1294,
#1305). The single-publisher fanout path is back to preview.7's throughput,
with large-payload fanout faster (#1309).

**Upgrade notes.**

- A Raft control plane needs every member upgraded before these take effect,
  each at its own metadata level. Until then the proposer leaves the new data
  out, the same on every member:
  - Level 9: an auth change and its revocation, and a refresh rotation, are
    single entries. Below it they are written as the two older entries they
    combine.
  - Level 10: stream incarnations (an upgraded member refuses the
    `stream_incarnations` finalize with 409), and deletes that take shard
    assignments and replica reports.
  - Level 11: a replica report's `by_round`. Below it, leaders are failed over
    on their lease.
  - Level 12: storage identity. Below it, followers read as unverified.
  - Level 13: a report's `leader` and `node_incarnations`. Below it, placement
    reads reports as at level 12.
  - Level 14: cache incarnations (an upgraded member refuses the
    `cache_incarnations` finalize with 409). Below it, caches are created at
    incarnation 0 and no cache delete records a tombstone.
  - Level 15: a report's `given_up`. Below it, placement replaces a leader that
    gave a shard up only on its storage identity.
- A Postgres control plane runs migrations `0027` through `0033` on start.
- `stream_incarnations` and `cache_incarnations` are finalized by an operator
  after the upgrade: every control-plane member at level 10 and 14, and every
  broker on this release, first. With Postgres, upgrade every instance before
  finalizing, since an older instance still running after the finalize cannot
  create streams or caches. See the upgrades page.
- A cluster that ran an unreleased build at metadata level 10 to 13 and logged
  a stream create that names no incarnation, or its delete, replays it
  differently now and must rebuild those members from a snapshot (#1287).

### Security
- The Python and TypeScript SDKs read their CA file with `rustls-pki-types`
  instead of the unmaintained `rustls-pemfile` (RUSTSEC-2025-0134), and
  `deny.toml` no longer ignores that advisory (#1255).
- A revoked gateway can no longer delegate with a `felix-controlplane` token
  it got before the revocation (#1205). `/token/delegate` checked the
  revocation cutoffs against the user's token only, and trusted
  `token.delegate` from the caller's token, which stays valid for its TTL. Now
  `/token/delegate` and `actor_token` on `/token/exchange` refuse, with
  `actor_refused`, a gateway whose token predates a revocation of it or that
  current RBAC no longer grants `token.delegate`. A refresh of a user chain
  bound to a gateway is refused, and the chain ended, once RBAC no longer
  grants the gateway `token.delegate`.
- Revocation cutoffs are read on the Raft leader when minting or delegating,
  so a member that has not applied a revocation yet no longer mints past it.
- Deleting an IdP issuer, or narrowing or replacing what it trusts (an
  audience dropped, the subject or groups claim changed, or `jwks_url` or
  `discovery_url` changed), revokes the tenant's sessions, as removing a rule
  that reached an IdP group does. Adding an audience revokes nobody.

### Added
- `felix_client::Seed` and `ClusterClient::connect_seeds` (#1227): a cluster
  client's seeds can be `host:port` names as well as addresses. `connect` and
  `connect_with_policy` still take `SocketAddr`s and are unchanged.
- Brokers export `felix_revocation_feed_last_success_seconds` (set when they
  start following the feed, then at each good poll) and
  `felix_revocation_feed_poll_errors_total`, and log a warning, repeated every
  minute, while they cannot poll the revocation feed. `docs/auth.md` now states
  how revocation fails open meanwhile, and the clock-skew bound on revocation
  cutoffs across control-plane members.
- Replay rings and cache watch queues are bounded by bytes as well as entries
  (#1201). `FELIX_REPLAY_RING_MAX_BYTES` (64 MiB per stream shard) drops a
  ring's oldest records first; `FELIX_CACHE_WATCH_MAX_BYTES` (64 MiB per watch)
  ends a watch that would go over as lagged, as a full queue does. Each has an
  optional broker-wide `_TOTAL`. New gauges: `felix_replay_ring_bytes`,
  `felix_cache_watch_queue_bytes`.
- Brokers exchange storage identities in the peer handshake, behind a new
  capability bit, `STORAGE_IDENTITY` (`1 << 10`), so an older peer sees the
  frames it always did (#1266). A leader asks for each follower's identity at
  the start of every exchange and starts the follower's cursors over when it
  changes, so a follower that lost its disk is no longer reported caught up
  on an idle shard. Replica reports carry the identity each follower was
  counted under as `replica_storage_ids`, omitted when empty. Placement does
  not read it yet.
- Each broker data directory now has a storage identity (#1266): 16 random
  bytes kept in `<FELIX_DURABLE_STORAGE_DIR>/storage-id`, created on the first
  start, kept across restarts, and replaced when the file is missing or does
  not decode. A broker sends it as `storage_id` with its registration; a
  broker without durable storage sends a new one each start.
  `felix-broker restore-point` writes a new one.
- Changelog entries are now collected from `changelog.d/` fragments, one file per
  change, so pull requests no longer conflict on `CHANGELOG.md`.
  `scripts/changelog_assemble.py` folds them into the release section, and the
  release workflow refuses a tag while fragments remain. Entries written directly
  in `CHANGELOG.md` still work. See `changelog.d/README.md`.

### Changed
- A subscription's feeder takes room in its writer-lane share without a lock
  or a wakeup registration, and a written frame notifies only when the feeder
  is waiting. The byte gauges (`felix_sub_egress_bytes`,
  `felix_sub_queue_bytes`, `felix_cache_watch_queue_bytes`,
  `felix_replay_ring_bytes`) are looked up once per subscription or ring
  instead of on every batch, and a replay ring reports once per publish.
- **YAML parser: `serde_yaml_ng` replaced by `serde-saphyr` (#1211).** The broker,
  control plane and `felix-client` read their config files with
  `serde-saphyr` 1.3, a pure-Rust parser. `serde_yaml_ng` pulled in
  `unsafe-libyaml`, which is unmaintained (RUSTSEC-2024-0449). `felix-client`
  users get the new dependency in place of `serde_yaml_ng`. A config file that
  loaded before loads to the same values, and the 1.1 spellings that were
  refused still are: `yes`/`no`/`on`/`off` for a boolean, `0777`, a `<<` merge
  key, a duplicate key, an unknown key. Some inputs behave differently:
  - Now accepted: a quoted number or boolean (`max_frame_bytes: "1024"`,
    `ack_on_commit: "true"`), `1_000`, a file that is only `~` or `null`, and
    a tab before the first key.
  - Now refused: an explicit tag that contradicts the setting's type
    (`!!str 5` for a number, `!!int "5"` for a string); a tag the parser does
    not know (`!custom x`, which used to read as `x`); and a bare or
    null `tls.cert_path`/`key_path` in the control plane file (`cert_path:` or
    `cert_path: ~`), which used to be read as the path `""` or `~`. A quoted
    `cert_path: ''` is still accepted, as before. `!!binary` on a string
    setting is still kept as written, not decoded.
  - Parse errors name the key and give a line and column. A wrong-typed
    value is no longer quoted, since it could be a token; an unknown enum
    value still is.
  - `--print-config` puts double quotes, not single quotes, around strings
    that need them, and also quotes `yes` and `1_000`. The output still reads
    back to the same values.
- An auth change that takes rights back (an RBAC rule removed, an issuer
  deleted or narrowed) and its revocation are one store write: one Raft entry
  (metadata level 9) or one Postgres transaction. A failed request changed
  nothing and is safe to retry. Below level 9 the Raft proposer writes them
  separately, as before.
- `/token/refresh` does its store reads before spending the refresh token, and
  spends it in the same write that stores the replacement (Raft level 9), so a
  failed refresh no longer turns the client's retry into a replay that ends
  the chain.
- `/token/delegate` reads the subject's and the caller's revocation cutoffs in
  one leader read.
- A spent refresh token presented again with the right secret within
  `FELIX_REFRESH_REUSE_GRACE_SECONDS` (30 by default; 0 turns it off) of its
  rotation, while its replacement is unused, gets a working token instead of
  revoking the chain. This covers a refresh whose answer was lost and two
  concurrent refreshes. Replay detection is blind for that window. Postgres
  migration `0027_refresh_token_rotation`; under Raft, metadata level 9.
- Deleting an IdP issuer the tenant does not have answers `404` and revokes
  nobody.

**Upgrade note.** A Raft control plane needs every member at metadata level 9
before auth changes and their revocations, and refresh rotations, are single
entries.
- `FELIX_SUB_QUEUE_MAX_BYTES` now counts only what waits in a subscriber's
  broker queue, and its default drops from 256 MiB to 128 MiB (#1195). Frames in
  the writer lanes count against a new per-connection bound,
  `FELIX_SUB_EGRESS_MAX_BYTES` (256 MiB), shared out equally among the
  connection's subscriptions, so one whose stream stalls stops at its share and
  never holds up the others. It is not a hard ceiling: a subscription with
  nothing in the lanes always admits one batch, so each can hold the larger of
  its share and one batch. `FELIX_SUB_QUEUE_MAX_BYTES_TOTAL` still covers a
  batch until it is written. New gauge: `felix_sub_egress_bytes`.
- **Upgrade notes for the follower-suspicion fixes (#1247).** The order check
  on finalizing fleet features runs on the control-plane member that serves the
  `finalize` request. During a rolling control-plane upgrade a member still on
  the previous release skips it, so finish upgrading every member before
  finalizing `majority_ack`, `lease_free_reads` or `fenced_caches`, or finalize
  them in order: `generation_start` first, then `majority_ack`, then the other
  two. A Raft control plane records a report's `by_round` only once every
  member is at metadata level 11; until then placement fails a leader over on
  its lease, not its followers' word. A Postgres control plane runs migration
  `0029` on start. Remove `FELIX_QUORUM_READS=lease` before upgrading a fleet
  that has finalized `lease_free_reads`; otherwise each upgraded broker is
  refused at registration. The refusal names the variable: unset it and
  restart the broker.
The PR performance comment now marks a change that is 10% or more worse but not statistically significant as inconclusive rather than passing, and shows each row's trial spread. Before this, a noisy cell could more than double its latency and still get a green mark.

### Fixed
- A leader that crashed under `FsyncMode::Periodic` (the default) or `None`
  and restarted before it was failed over no longer reopens its old
  generation with a log that may be short of what it acknowledged (#1295).
  Under `Quorum` it and a follower that lagged behind the lost records made a
  majority and could write over acknowledged offsets. A start that rotated
  the storage id now leads no replicated shard from a copy that may be short:
  the copy it led, and one it followed at an older generation than it is
  named leader at until a leader ships to it again. The open is refused
  before it writes anything, and the copy is given up on disk as a ballot
  naming no leader (`DiskLog::give_up_generation`), so no later start leads
  it either. Replication passes over such a shard meanwhile, so nothing
  ships, reports or counts toward a mark at the old generation, and the
  broker refuses a successor's promotion fence from that copy in any replica
  set but two. Instead it asks every follower where its copy ends and
  reports that, flagged `given_up` (an optional report field, stored by the
  control plane at Raft metadata level 15 and in Postgres migration 0033). Replica reports name the leader's own storage id
  (`replica_storage_ids`). Placement promotes a follower the report names
  caught up once the leader is registered under another id or reports it gave
  the shard up, without waiting for its lease. When a fresh report from the
  restarted leader measures every follower and none holds more than it does,
  placement names it leader again at a new generation, so a `Leader` stream
  whose followers lagged does not wait for an operator. Otherwise the shard
  waits. A shard with no followers is led from its only copy as before, and
  a clean restart is unchanged. TLA+: `FelixShardLeaderCrashKeepsGen.cfg` and
  `FelixShardLeaderCrashReclaimBlind.cfg` (violate `AckedSurvive`),
  `FelixShardLeaderCrashGivesUp.cfg` and `FelixShardLeaderCrashReclaim.cfg`
  (pass).
- A follower that crashed under `FsyncMode::Periodic` (the default) or `None`
  is no longer counted, or promoted, on records it acknowledged before the
  crash and may have lost (#1284). The broker now keeps
  `<data dir>/run-state`: it records a run under way before any store opens,
  and a clean stop once a drain has flushed every store with nothing cut
  short and no log poisoned. A start that finds no clean stop after a
  `Periodic` or `None` run writes a new storage id before it registers, so
  leaders copy the follower again and placement stops counting its old
  reports. A clean stop, and a crash under `OnCommit`, keep the id. The
  first start on this release rotates only if startup would repair a shard,
  so an orderly roll keeps every id. A leader's own crash is covered by #1295,
  below. `felix-broker restore-point` records a
  clean stop when it finishes. The shutdown drain now flushes the cache,
  consumer-group, dead-letter and counter logs too, not only stream logs
  (`Broker::shutdown_storage`, `StorageApi::shutdown`). TLA+:
  `FelixShardCrashKeepsId.cfg` (the passing case with a partial
  suffix loss is too large for CI and is not model-checked).
- Placement no longer counts a wiped follower from a report its leader made
  over a connection to the follower's old process (#1281). The window was
  open only while brokers or control-plane instances were being rolled and
  the follower's registration lost its storage identity. A follower now gives
  its node incarnation in the peer handshake beside its storage identity (the
  new `NODE_INCARNATION` peer bit), the leader starts a follower's copy over
  when its storage identity changes, or its incarnation when it sends no
  storage identity, and reports carry the incarnation it measured
  (`replica_incarnations`). A follower that sends none still gets the
  incarnation registered when the report arrives. `PeerRequester::storage_identity`
  is now `identity`, returning a `PeerIdentity`.
- Deleting many streams at once, as a namespace delete does, starts one
  thread per store to remove the retired directories instead of one per
  directory, which raced on the same entries and logged spurious warnings.
  Directory renames and stream marker and floor writes during a delete no
  longer run on the async workers. `Broker::restore_stream_marker` is now
  async.
- With `FELIX_REPLAY_RING_MAX_BYTES_TOTAL` set, a busy stream could keep
  every other stream's replay ring empty, since a ring made room only from its
  own records. A ring with nothing left to give up now keeps its newest batch,
  exceeding the total by at most that batch.
- The power-loss test model no longer mixes up a file with an earlier one that
  had the same inode number (#1221). A file created after another was deleted
  could get its inode number, and the model then spliced the new file's bytes
  onto the old one's, or gave a deleted name whose unlink was not flushed the
  new file's bytes after a crash. Files are now told apart by birth time and
  inode generation as well.
- A broker following the control plane's catalog no longer misses tenant,
  namespace, stream or cache changes (#1224). Three ways to lose one are
  closed, on Postgres and in memory: a snapshot now reads its items and its
  `next_seq` at one point, so a delete landing between the two reads is no
  longer counted but unseen; Postgres hands out each change table's `seq` in
  commit order, so a reader can no longer pass a change that is still
  committing; and a full page of changes (`FELIX_CONTROLPLANE_CHANGES_LIMIT`,
  1000 by default) answers with the seq after its last change instead of the
  feed's tail, which skipped everything past the first page. The node and
  shard-assignment feeds had the same page bug and are fixed too. Brokers now
  follow each feed page by page within a sync pass, up to 64 pages. The wire
  format is unchanged; an older broker against a fixed control plane catches
  up one page per sync interval.
- A broker no longer moves a change-feed cursor backwards (#1224). On Raft a
  control-plane member answers from its own applied state, so a broker whose
  request reached a lagging member could replay changes it had already applied
  (a stale delete removing a stream created again since) or, for shard
  assignments, re-snapshot onto the member's older view. The catalog sync and
  the shard watch now ignore an answer from behind what they applied and ask
  again. Once a feed has answered from behind for 60 s it is taken as reset,
  and the broker takes a new snapshot of it.
- A Postgres catalog write that waits more than 5 s for other writes to the
  same change feed now gives up with a retryable 503 `unavailable`, and writes
  queued in one control-plane instance no longer hold pooled connections while
  they wait, so a long cascading delete cannot starve reads (#1224). The
  commit-order guarantee holds once every control-plane instance runs this
  release. A Postgres write that gives up waiting answers 503
  `busy` (nothing written, safe to retry); `felixctl` retries only `busy`, up
  to three times over about two seconds. A Raft 503 `unavailable` may have
  committed, so it is not retried.
- The durable mark no longer moves backward (#1220). A background roll's seal
  that finished after a flush had already covered the new segment set the mark
  back to that segment's header, and on an idle shard nothing moved it forward
  again. After a power loss, rot in acknowledged records of that segment was
  then repaired as a torn tail instead of refused. The mark now only moves
  forward, except on a truncation or reset, and a seal that started before a
  truncation leaves the mark alone.
- A `ClusterClient` recovers when every broker changes IP at once, as in a
  rollout that restarts every pod (#1227). Reconnect dialled only the addresses
  it already held, and discovery needs one of them to answer, so the client
  failed every operation until it was rebuilt. When none of them answers, it
  now resolves its seed names, and the names brokers last advertised, again
  and dials the new addresses. The names are looked up at the same time, each
  bounded to 2 s, without holding the lock every operation reads the client
  through, and at most once a second for a client and the identities derived
  from it, including when callers give up waiting. Discovery's names are
  looked up the same way. A seed name that stops resolving keeps its last
  addresses. felixctl and the
  Python, TypeScript and C clients pass the configured `host:port` through as
  a name instead of resolving it once at startup; a name that does not
  resolve at connect is still refused as an invalid argument.
- A `ClusterClient` reconnect replaces the client only if it is still the one
  the failing operation used. Every operation that failed on the same broker
  used to throw away whatever client was in place, including a fresh
  replacement, and dial again with the endpoint list it had read before
  waiting for the lock.
- A history campaign client no longer keeps publishing over a connection to
  brokers that restarted on new ports (#1223). A successful read or cache op,
  which opens its own connection, reset the client's count of failures in a
  row, so a client could spend most of the outage campaign waiting out 10 s
  publish timeouts, and the campaign fell short of its floor of cache puts.
  A failed op over the connection now reconnects at once when the address
  book changed since the client connected, and only ops over the connection
  count toward reconnecting.
- The power-loss test model no longer loses a sync it saw (#1218). When two
  flushes of one file overlapped, the one that read the file first could
  record its read last, so the model held less than the device would. A flush
  that read the active segment just before a background roll retired it could
  undo the seal's sync of that segment, and the nightly sweep then built
  crashes that cut a sealed segment short and failed when recovery refused
  them. Each capture now takes a ticket before it reads, and an older read
  never replaces a newer one. Storage itself is unchanged.
- A client can no longer split one shard across two writers by routing with
  the width of a stream that was deleted and created again at another width
  (#1067). The client declares the width it routed each keyed batch by in a
  new `publish_width` message, sent once per width per publish stream, and a
  broker advertising the new extended feature `FEATURE_PUBLISH_WIDTH` refuses
  a keyed batch routed by a width the stream does not have: acknowledged
  publishes fail with the new error code `stale_width` (`retry`, 17), and the
  client drops the width so the retry asks for the current one;
  fire-and-forget publishes are dropped. Against such a broker the Rust
  client also asks a stream's width again every 5 seconds while it publishes
  to it, so a fire-and-forget or idle client catches up. A `ClusterClient`'s
  widths and an idempotent producer's numbering follow the same rules, and
  their batches are declared by the width that routed or numbered them. Under
  a new width a producer starts the stream's sequences again under a fresh
  producer id for that stream, except while a batch on it is in doubt: that
  batch keeps the width and id it was numbered by until it settles, and a
  re-send under a width that has since gone is refused with an error saying
  so. The new `IdempotentProducer::abandon_in_doubt(tenant, namespace, stream)`
  gives such batches up and numbers the stream afresh under a new id; an
  abandoned batch may land twice. `IdempotentProducer::producer_id` keeps returning the first id; the new
  `IdempotentProducer::producer_id_for(tenant, namespace, stream)` returns the
  id a stream's batches go out under. Older brokers and
  clients exchange the frames they always did.
- `FELIX_SUB_QUEUE_MAX_BYTES_TOTAL` and `FELIX_SUB_QUEUE_MAX_BYTES` above 4 GiB were
  silently cut to 4 GiB. Larger budgets now hold as configured; above 4 GiB they count
  in units of 2 bytes (4-8 GiB), 4 bytes (8-16 GiB), 8 bytes (16-32 GiB) and so on, each
  batch rounded up to a whole unit (#1200).
- A consumer group could pass a record that was neither finished nor listed
  as dead. The dead letter is written before the cursor passes the record,
  but replication shipped cursors first, the two logs flush separately, and
  a follower's dead letters can be replaced by a newer leader's, so a copy
  could hold a cursor without the dead letter it relied on and serve it once
  promoted. Each cursor now records the dead-letter log it needs (its end
  and the generation that wrote it) and the group's origin; dead letters
  are synced before a cursor that needs them; and before a broker serves a
  shard's groups, a cursor that no longer stands is put back to the latest
  one that does or to its origin, never removed. Dead letters ship before
  cursors. A promoted stream leader fences both group logs in one round
  beside its records, takes the dead-letter log of the replica furthest
  ahead and merges that replica's cursors into its own, on replicas that
  offer the new internal capability `GROUP_FENCE` (`1 << 8`). Group logs
  carry generation labels like the records, and a `Quorum` stream's report
  leaves out a follower short of the pair a majority holds. The cursor
  value is a new 33-byte layout, written once the fleet finalizes the new
  `group_cursor_dependencies` feature, and by a single broker from the
  start; an older build cannot read it (#1202).
- A long counter-log catch-up now reports progress as it goes (#1199). Counters ship
  in the same five-second slices as records, so placement no longer drops a restore
  that is still moving as stalled.
- A stream deleted and created again under the same name no longer reopens
  the deleted stream's logs once the fleet finalizes the new
  `stream_incarnations` feature (#1208). Each created stream then gets an
  `incarnation`, higher for every creation of its name (the control plane's
  clock, raised above the name's last deleted one), carried in the catalog and
  the shard assignments, and brokers keep each incarnation's records, group
  positions and dead letters in directories named with it. Every stream
  delete after the finalize, cascades included, records a tombstone for the
  name, kept for good, served in `GET /v1/streams/snapshot` as `tombstones`
  and on the `Deleted` change as `deleted_through`. A broker deletes a
  stream's data only on one of those, or on an operator's removal: every
  incarnation up to the one named goes from every store, through `.deleted/`
  and a marker under `.streams/` that lets a delete cut short finish at the
  next start. A broker that was down through a delete and a recreate deletes
  the old data from the snapshot's tombstones. It never moves a name to a
  lower incarnation or one the control plane deleted, and refuses a record
  without the incarnation for a name it has seen incarnated, counting both in
  `felix_broker_stream_incarnation_refused_total`. A delete from before the
  finalize keeps the data as before, so a stream created again at
  incarnation 0 reopens it consistently with the quorum marks kept for it.
  The first assignment of an incarnated stream's shard takes its change's
  sequence number as its generation. A control-plane restore can still make
  that equal to a deleted incarnation's, so leaders keep follower positions
  and quorum marks per incarnation too, replica reports carry an optional
  `stream_incarnation` that the control plane checks against the
  assignment's, and a stream delete takes its shards' replica reports in the
  in-memory and Raft stores as Postgres already did.
  A follower refuses replication for an
  incarnation it does not hold (the new internal `Incarnated` frame, kind
  40). The catalog sync moves past each change it applies, a shard assigned
  before its stream registers waits without holding up the others, and a
  stream whose namespace or tenant was removed first is still removed when
  its cascading delete arrives. Existing streams are incarnation 0 and keep
  their directory names.
  `felix-broker inspect segments` takes `--incarnation`; backup points carry
  the incarnation, and `restore-point` sets each stream's back to the
  point's. A broker joining a fleet with many deleted names records their
  tombstones with one flush, and `POST /v1/resources` answers with the
  incarnation the store gave each stream. Once incarnations are finalized, a
  create proposes the clock even while a Raft member has not yet heard from a
  peer since it restarted. Such a peer counts at level 10 then; a peer that
  answers with a lower level still holds level-10 commands back.
- Upgrade notes for `stream_incarnations` (#1208): it needs every Raft
  control-plane member at metadata level 10 and every broker on this release
  before it can be finalized. A Postgres control plane runs migration `0028`
  once for the database. An older Postgres instance still running after the
  finalize cannot create streams, and the database stamps its shard
  assignments with the stream's incarnation, but brokers refuse its catalog
  answers for incarnated streams, so upgrade every instance before
  finalizing.
- A cache deleted and created again under the same name no longer serves or
  replicates the deleted cache's entries and counters once the fleet finalizes
  the new `cache_incarnations` feature (#1209). Each created cache then gets
  an `incarnation`, carried in the catalog and its shard assignments, and
  brokers keep each incarnation's cache and counter logs in directories named
  with it. Every cache delete after the finalize, cascades included, records a
  tombstone served in `GET /v1/caches/snapshot` as `tombstones` and on the
  `Deleted` change as `deleted_through`, and brokers delete a cache's data,
  from both stores, only on one of those or on an operator's removal, so a
  broker that was down through the delete still deletes it. Cache and counter
  replication requests name the incarnation and a follower holding another
  refuses them. Stale registrations are refused and counted in
  `felix_broker_cache_incarnation_refused_total`. Finalizing needs every Raft
  member at metadata version 14; Postgres gets migration 0032. Existing caches
  stay at incarnation 0 with their directories and data. A broker without
  durable storage drops a deleted cache's entries.
- `Broker::remove_cache` is now an operator's removal and deletes the cache's
  data; the catalog path uses `Broker::remove_cache_from_catalog`.
- Raft members on different builds no longer diverge when a finalize of
  `cache_incarnations` or `stream_incarnations` is committed through a member
  that predates it. Create and delete entries now carry an `incarnations`
  flag (metadata level 14), set only once every member is at level 14, and
  apply decides incarnations and tombstones from the entry alone (see
  `docs/metadata-raft-design.md`).
- Rolling a `v0.6.0-preview.7` Raft control plane to this release no longer
  splits it if `stream_incarnations` is finalized through a preview.7 member
  (which accepts the unknown finalize): a stream create from an older
  proposer that names no incarnation is stored at 0, and its delete records no
  tombstone, on every member. Clusters that ran an unreleased build at
  metadata level 10 to 13 and logged such an entry replay it differently now
  and must rebuild those members from a snapshot.
- A broker that held a deleted stream's shard now takes the recreated stream's
  assignment even when its generation is lower, as after a control-plane
  restore rewinds the change seq (#1209). Shard ownership is ordered by
  `(incarnation, generation)`, as the shard lifecycle already was. Deleting a
  namespace or tenant on the in-memory or Raft control plane now also removes
  its streams' and caches' shard assignments and replica reports, as deleting
  the stream itself and Postgres's cascade already did; before, a stream
  created again under the name was assigned as an update of the deleted one's
  shard. On Raft, deletes take shard assignments and replica reports this way
  only once every member is at metadata version 10, the same gate as stream
  incarnations; below it every member keeps what the older release keeps, so
  members never disagree.
- Under Raft, the leader refuses to add a control-plane member whose build is
  below the metadata version the group already uses, or that reports none;
  the error names both versions. That version is the one a finalized fleet
  feature needed (10 for `stream_incarnations`), or the newest one any
  committed entry needed, which the state machine now tracks and carries in
  its snapshot (#1209). A member already in the group that comes back on an
  older build, as after a lost volume, is no longer sent entries or a
  snapshot once it reports an older version, or while it has lost its log
  and not yet reported one; the leader logs it once and sets
  `felix_meta_raft_member_below_floor{member}` to 1. A held member that is
  behind gets no heartbeats either, so it may call elections the others
  refuse, and after a long hold it can cost one extra election once
  released. A member that is slow or unable to answer is not held. Either member would refuse entries the
  others apply and diverge from them. A held voter is one fewer failure the
  group survives until it is upgraded. A group that ran unreleased builds of
  main may have members whose tracked level differs, since those builds
  applied some entries without raising it; while such a member leads, it can
  admit or feed a member the others would hold.
- Truncation, reset and restore are refused on a log that has failed (#1222). A
  flush that failed to sync a retired segment marked the roll failed while its
  seal was still running, and a truncation could then cut that segment and
  report success before the seal padded it back with zeros.
- A truncation or reset no longer races a background segment roll (#1222). The
  roll's seal could put back the length a truncation had cut, or cut off records
  appended after it. Truncation, reset and restore now wait for the seal.
- Placement takes a follower's word against a leader only when that leader's
  own replica report says it serves the shard by round (`by_round`): it
  acknowledges by its followers and confirms its reads by a round (#1247).
  Before, a leader still reading on its lease could be replaced while that
  lease was valid and keep serving consumer-group writes and state reads,
  either because it ran with `FELIX_QUORUM_READS=lease` or because it had not
  yet heard on a heartbeat that the fleet finalized `lease_free_reads`. A
  report without the field, from an older broker, reads as the lease. The
  flag counts only from the leader's current node incarnation, so a leader's
  report from before a restart no longer counts once it registers again. A
  placement pass that read the old incarnation can still act on that report,
  so in a fleet that reads by round a restarted leader refuses consumer-group
  writes, which it would acknowledge on its lease alone, until a replication
  pass over the shard made after it registered. A pass that ran before
  registration answered saw no fleet features and does not count.
  Under Postgres it counts only with the report that set it, so a control
  plane on the previous release cannot leave a stale one behind. Postgres
  migration `0029_replica_report_by_round`; under Raft, metadata level 11.
- A broker started with `FELIX_QUORUM_READS=lease` no longer reports
  `lease_free_reads`. The finalize dry run names it, and the finalize is
  refused while it serves; once the feature is finalized such a broker is
  refused at registration, like one with `FELIX_INTERNAL_FENCE=false`.
- Placement fails a `Quorum` stream over on its followers' word only once
  `generation_start`, `majority_ack` and `lease_free_reads` are all finalized,
  which is what brokers need to acknowledge and read without the lease
  (#1247). Before, a fleet with the last two but not `generation_start` could
  have a live leader replaced while it still served reads on its lease. The
  control plane now refuses with 409 to finalize `majority_ack` before
  `generation_start`, and `lease_free_reads` or `fenced_caches` before both;
  the finalize dry run lists what is missing as `requires`. A fleet that
  already finalized them out of order fails over on the lease until
  `generation_start` is finalized.
- A failed replica commit-offset write is retried once a second until it lands, rather than only when the leader's next batch arrives, which never happens on an idle shard. A closed log now refuses to write its replica state (#1248).
- A replica commit-offset write that failed was not retried until the offset rose. The next batch carrying the same offset now writes it again. The follower still acknowledges the batch when the write fails, since no acknowledged record depends on the offset (#1248).
- `felix_broker_promotions_opened_total` now counts a promotion when the
  shard is let go to serve rather than when its fence finishes, so a refused
  open that is retried is counted once (#1250).
- `group_describe` and the dead-letter list now check that the broker still
  leads the shard, as state reads do (#1252). A deposed leader could answer
  them from stale state. They are refused with `shard_unavailable` on a lapsed
  lease, or `leadership_lost` when a round finds a newer leader.
- A broker promoted before its registration answered no longer opens a shard
  on the lease (#1261). Until then its fleet view is empty, so on a fleet that
  finalized `generation_start` and `majority_ack`, an unreachable old leader
  read as a peer without the fence and the shard opened without fencing a
  majority, which could lose records the old leader acknowledged. The shard
  now stays closed until the broker has its fleet view, then fences as usual.
- A Raft control plane restarted with one member down no longer drops storage
  identities from registrations and reports until that member answers. A
  member that has not answered counts at the level the log already depends on,
  not 0. Before, a wiped follower's registration then cleared its identity and
  an older report could promote it empty.
- A follower without a storage identity now counts only from a report taken
  at its current incarnation. The control plane stamps each report with the
  leader that made it and every named node's registered incarnation.
- A leader that dies partway through a move no longer leaves its last report
  to expire because the move's steps raised the generation (#1250). The
  report stays believed while its leader is still the assignment's leader.
- A `Leader` shard is no longer promoted on a previous leader's report once
  another node leads: what the new leader acknowledged may be on it alone. A
  new leader that dies before its first report leaves the shard waiting for
  it; before, it was promoted on the old report for a while and then stalled.
  `Quorum` shards still promote on it. Postgres migration
  `0031_replica_report_stamp`; under Raft, metadata level 13.
- Placement no longer promotes a follower whose storage changed since its
  leader's last report (#1266). The control plane keeps each broker's
  registered storage identity and the identity each report names for every
  follower, and counts a follower only while the two match. A follower that
  lost its disk comes back under a new identity and is not promoted, even on a
  fresh report. One that only restarted keeps its identity and still counts.
  A follower with no identity on either side (an older broker or control
  plane) is judged by the report's age alone, as before.
- A dead leader's last replica report no longer expires while placement or the
  control plane is slow, which left the shard unplaceable until an operator
  abandoned it (#1250). While the assignment is still at the report's
  generation and the leader is down, the report's age is measured to the
  leader's last heartbeat, for followers whose identity matches. A live
  leader's report still expires. Registration answers 400 for a malformed
  `storage_id`. Postgres migration `0030_storage_identity`; under Raft,
  metadata level 12.
- A `Quorum` leader counts a follower's confirmed position toward the mark only after the follower has answered in the same pass, over a connection carrying the storage identity the position was learned under. A follower level with the tail is sent its last record again while the mark lags its position. A follower wiped after confirming more than the mark, beside another that failed fast, could release records only the leader held. The counter mark follows the same rule (#1266).
- A leader that crashed under `periodic` or `none` and gave its shard up is
  replaced by a follower that holds at least what it kept, and named leader
  again only when every follower holds less (#1314). Its probe now reports a
  follower level with it as caught up, so the outcome no longer depends on
  whether the control plane sees the leader's new storage id or its probe
  first. A follower counts from the probe only when measured under the
  identity and incarnation it is registered at now.

### Performance
- A subscription's feeder gives a batch back to `FELIX_SUB_QUEUE_MAX_BYTES` once
  its frame is in the writer lanes, not before encoding it. The earlier release
  sat on the delivery path and cost single-publisher streams 1-2% throughput
  against 0.6.0-preview.7.

### Documentation
- Without `FELIX_SUB_QUEUE_MAX_BYTES_TOTAL`, each subscriber can hold up to
  `FELIX_SUB_QUEUE_MAX_BYTES` or its largest batch, whichever is larger, and with the
  per-subscriber bound at `0` only queue capacity times batch size limits it; the docs now
  say so and recommend setting the total in production. They also say that under `block` one subscriber that stops reading holds
  a shard's publishers with no timeout, and that the replay ring and cache watch queues are
  bounded by entry count only (#1201).
- The replication design no longer says a lagging non-successor follower is skipped while
  a shard drains: it is not gated on, but the drained pass still ships to it and waits.
- Design for replicas electing a leader while the control plane is down
  (#1009), not built yet: "Electing without the control plane" in
  `docs/replication-design.md`, with pre-vote, stickiness, a joint fence on
  every set change, kept with the set and acknowledged on jointly until the
  control plane flips to the new set, which it does only after the joint
  fence; cut-overs that wait for the drain; and the failover bound. The TLA+ model gains `SetCheck`,
  `JointFence`, `Adopt`, `AdoptMatch`, `Swaps` and `PreVote`, the persisted
  `setGen`, `RefuseStaleSet`, `CpAdopt`, the `Swap` cut-over and the
  `AdoptedMatchesOpened` and `SetChangesJoint` invariants, and
  `AckedHeldByLeader` is checked per generation where replicas elect. New
  configurations: `FelixShardElectSwap.cfg` and its no-joint twin,
  `FelixShardElectAdopt.cfg` (two writes nightly), `FelixShardElectAdoptPromote.cfg`,
  `FelixShardElectPreVote.cfg`, `FelixShardElectStepDown.cfg`,
  `FelixShardElectNoBallotAcks.cfg`, and the `FelixShardWalkElect.cfg` and
  `FelixShardWalkElectSwap.cfg` walks with their twins.
  `FelixShardElectHandoff.cfg` now runs with the set check on.

## [0.6.0-preview.7] - 2026-10-11

The seventh preview of 0.6.0. Subscriber memory on the broker is now bounded
by bytes end to end: each subscriber queue, and the writer lanes behind it,
stop at `FELIX_SUB_QUEUE_MAX_BYTES` (256 MiB by default) as well as at their
entry count. The bound is sized so a subscriber keeping up at line rate with
4 MiB batches never reaches it. Under the `block` policy, one full subscriber
no longer holds up a batch's fanout to the others. Revoking a principal now
ends the streams its tokens already opened, with the new `revoked` error code,
and a subscription whose stream is deleted ends with `stream_deleted` for
clients that offer it. `ClusterClient::with_identity` lets a gateway act as
another user over shared cluster connections, and a delegating gateway can
hold a connection-only broker token instead of a grant it never uses.
Replication and placement fixes: group and dead-letter logs ride each
follower's exchange, a new `Quorum` copy is seated only once the leader names
it caught up, and a counters-only cache restore is no longer dropped as
stalled.

**Upgrade notes.**

- A Raft control plane needs every member upgraded before revocation (metadata
  level 7) and counter-offset reports (level 8) take effect. Until then the
  revoke endpoint answers `409` after revoking the refresh tokens, and reports
  are recorded without counter offsets.
- A Postgres control plane runs migrations `0025` and `0026` on start.

### Added
- Subscriber queues on the broker are bounded by bytes as well as entries.
  An entry is a whole published batch, so the count alone let one slow
  subscriber hold up to 4096 batches of up to 16 MiB each. Each queue now also
  stops at `FELIX_SUB_QUEUE_MAX_BYTES` of payload (256 MiB by default, `0` for
  none), and the queue policy handles a full byte bound as it handles a full
  count: `drop_new` drops the batch for that subscriber, with the same offset
  gap and drop counters, and `block` waits. A batch larger than the bound
  still goes into an empty queue. `FELIX_SUB_QUEUE_MAX_BYTES_TOTAL` (off by
  default) caps the bytes held across all subscriber queues, at the cost of
  isolation between subscribers. New metrics: `felix_sub_queue_bytes` and
  `felix_sub_queue_byte_dropped_total{bound}`. `Broker` gains
  `with_subscriber_queue_max_bytes` and `with_subscriber_queue_max_bytes_total`
  (#1157, #1189).
- A delegating gateway no longer needs a broker grant it never uses. A
  principal holding `token.delegate:tenant:{tenant_id}` can exchange for a
  connection-only broker token, its own subject with no permissions, by
  sending `"requested": [], "permissions": []` to `/token/exchange` (or the
  dev-token bootstrap endpoint). Its shared connections authenticate with it,
  and every request still runs under the user's delegated token. Refresh
  checks `token.delegate` again and ends the chain once it is removed. Anyone
  else asking for no permissions still gets `403` `no permissions` (#1130).
- `ClusterClient::with_identity(tenant_id, token_provider)` and
  `ClusterClient::with_identity_token` act as another user over the cluster
  client's connections (#1129), as `Client::with_identity` does for one
  broker. The result is a `ClusterClient` with its own routing state that
  follows moved shards, redirects and failovers, reaching each broker over the
  parent's connection to it, so a gateway sharing connections keeps a user's
  subscription across a shard move and still holds one connection per broker.
  The Python `Client.with_identity` and `AsyncClient.with_identity` and the
  TypeScript `Client.withIdentity` wrap it with a fixed token. No wire change.
- Revoking a principal ends what its tokens already opened, on every broker,
  within about one control-plane sync interval (#1132). Until now a revoked
  principal kept its open subscriptions, cache watches, publish streams and
  Kafka connections until its token expired. `POST
  /v1/tenants/{t}/refresh-tokens/revoke` now also records a revocation, and so
  does removing an RBAC policy or role assignment, for everyone the rule
  reached (the whole tenant when it reached an IdP group). Brokers poll the new
  `GET /v1/principal-revocations/changes` feed, refuse broker tokens issued at
  or before a revocation, and end the streams they opened with the new
  `revoked` error code (16, `fatal`): an `error` on a control stream, or as the
  last frame on a subscription's or cache watch's event stream. A Kafka
  connection is closed at its next request. Under the Raft store this is
  metadata version 7, and until every member has it the revoke endpoint
  answers `409` after revoking the refresh tokens. See
  [docs/auth.md](docs/auth.md#revoking-a-principal).
- `CacheWatch::refusal` in the Rust client says why the broker ended a watch
  with an error, such as `revoked`. A subscription ended that way returns the
  `BrokerError` from `next_event` instead of an "unexpected message" error
  (#1132).
- The subscriber byte bounds also cover the broker's writer lanes. A batch's
  bytes stay held until the frame carrying it is written to the subscriber's
  QUIC stream, so frames queued behind a flow-controlled subscription count
  toward `FELIX_SUB_QUEUE_MAX_BYTES` instead of piling up in the lanes by entry
  count alone (up to 64 frames of up to 16 MiB each per subscription). Under
  `drop_new` the next batch is dropped at the subscriber queue as before;
  publishers still never wait. `SubscriptionReceiver` gains `recv_held` and
  `try_recv_held`, and `HeldBytes` is public (#1163).
- A subscription ended because its stream was deleted now says so. The broker
  sends `stream_deleted` as its last frame to a client that offered the new
  extended feature bit `FEATURE_STREAM_DELETED`; any other client sees the
  stream end as before. Removing a stream used to leave its subscribers
  waiting on a feed nothing would end. The Rust client reports it as
  `Subscription::stream_deleted` and `ClusterSubscription::stream_deleted`,
  and a sharded subscription yields `ShardEvent::StreamDeleted` for each shard
  instead of trying to resubscribe it (`StreamDeleted` in Python,
  `streamDeleted` in TypeScript) (#1119).

### Changed
- A broker closing a shard it no longer has any role in tells a reader still
  attached that the shard moved, naming its current leader, rather than just
  ending the stream. `Broker::close_stream_shard` takes the handoff (#1119).

### Fixed
- Under the `block` queue policy, one subscriber at its byte or entry bound no
  longer holds up the rest of a batch's fanout. The broker queues the batch
  for every subscriber with room first and waits only on the full ones, so a
  fast subscriber gets each batch as soon as it is durable. Each subscriber
  still receives batches in publish order. The latency demo now passes
  `FELIX_SUB_QUEUE_MAX_BYTES` and `FELIX_SUB_QUEUE_MAX_BYTES_TOTAL` to the
  broker it builds (#1179).
- The Node client returns `null`, as `index.d.ts` says, for an absent field on
  a delivered item: `laggedResumeFrom`, `change` and `shardMoved` on a cache
  watch item, `value` on a cache change, `offset` on an event, `event`,
  `lostError` and `recovered` on a sharded item, and `resumeFrom`, `nodeId` and
  `addr` on a shard move. They came back `undefined`, so a caller testing
  `!== null` read every cache watch item as a lag notice (#1140).
- The cluster test harness's `wait_for_replication` now waits until the
  control plane holds a report naming a follower at the leader's current tail.
  It used to return once the leader had shipped anything, which the harness's
  start-up publish already guaranteed, so a test that killed the leader next
  could fail over without the records it had just published (#1136).
- Right after a broker died, a stream with consumer groups could hold each
  replication pass on it for a request timeout or a dial: the group cursor and
  dead-letter logs shipped to every follower at the end of the pass, and the
  next publish waited behind that pass. They now ride each follower's
  exchange, as a `Quorum` cache's counters do since #1137, and so do a
  non-`Quorum` cache's counters (#1143).
- A new copy of a `Quorum` cache is no longer seated before it holds the
  cache's counter log. Seating checked only the cache log's offsets, so the
  set could count toward its majority a copy that promotion would refuse.
  A seat on a `Quorum` stream or cache now also waits until the leader's
  report names the copy caught up (#1139).
- A restore of a cache used only for counters is no longer dropped as stalled
  while it copies a large counter log. The stall window
  (`FELIX_SHARD_RESTORE_STALL_MS`) watched only the cache log's offset, which
  stays at 0 for such a cache. Replica reports now carry each replica's
  counter-log position (`replica_counter_offsets`, omitted for streams and by
  older brokers), and placement counts a move there as progress. The control
  plane stores it in the report (Postgres migration
  `0026_replica_report_counter_offsets`, Raft metadata level 8; below level 8
  reports are recorded without it) (#1164).

## [0.6.0-preview.6] - 2026-10-10

The sixth preview of 0.6.0, fixes to shard placement, broker readiness and the
control plane. A cluster started all at once now places its shards on all its
brokers: while its first broker registered less than
`FELIX_PLACEMENT_SETTLE_MS` ago (10 s by default), a new shard waits for as
many live brokers as its factor, and a restore that only tops up a nearly
empty shard no longer takes the move slot. A shard placed while its leader was
the only live broker now gets its other copies once more brokers join. A
broker fetches every tenant's signing keys before it reports ready, so after a
restart it no longer refuses forwarded writes, such as cache puts, while the
control plane is down. A stopped control-plane Raft member no longer claims
leadership, and a second SIGTERM sent just as the control plane starts
draining is no longer missed. The docs now give failover timings per case with
the default settings.

### Fixed
- A cluster started all at once now places its new shards on all the brokers
  it starts with. Placement ran as soon as the first one or two brokers had
  registered, so each shard got fewer copies than its replication factor, and
  restores added the rest one shard at a time behind the single move slot:
  eleven shards spent about 90 s short, and stopping a broker then could leave
  some without a majority. While the cluster's first broker registered less
  than `FELIX_PLACEMENT_SETTLE_MS` ago (10 s by default), a new shard waits for
  as many live brokers as its factor, and a broker registering runs placement
  at once. A restore that only tops up a short shard whose leader holds at
  most `FELIX_SHARD_MOVE_FENCE_MAX_LAG_RECORDS` records no longer takes a move
  slot, so a cluster whose shards did go short fills them together. The control
  plane logs when shards go short of their factor and when they are full again
  (#1151).
- A second SIGTERM sent to the control plane just after its readiness flipped
  to draining could be missed, so the pre-drain hold-off ran in full. The
  listener for it is now installed before readiness changes.
- A shard placed while its leader was the only live broker now gets the
  copies its replication factor asks for once other brokers join. Placement
  adds a copy only after the leader has reported at the shard's generation,
  and a leader with no followers never reported, so the shard stayed at one
  copy with `under_replicated: true` and nothing logged. A leader with no
  followers now reports itself, after its promotion fence as before (#1153).
- A broker fetches the JWKS of every tenant in its catalog when its first
  catalog sync lands, before it reports ready. It used to fetch them only when
  a client of that tenant connected, so a broker that restarted and then lost
  the control plane refused every write a peer forwarded to it, such as a
  cache put sent to a broker that does not own the key, until the control
  plane came back (#1148).
- A control-plane Raft member that had shut down still reported itself as
  leader and answered leader-only requests (heartbeats, expiry) from its last
  term's view. It now reports no leadership and refuses them with the same
  `unavailable` answer an instance without a leader gives, so callers move on
  to a live member (#1144).

### Documentation
- The failover docs said a lost leader is replaced in about a second, which is
  the cluster harness's 1 s expiry window. They now give each case with the
  defaults: a crashed Leader-stream or cache leader is marked down 18.75 s
  after its last heartbeat and replaced on the next placement pass, a SIGTERM
  hands leaderships off as planned moves, and a lease-free Quorum stream fails
  over about 5 s after its leader goes quiet (#1152).

## [0.6.0-preview.5] - 2026-10-10

The fifth preview of 0.6.0, mostly fixes to shard restores and replication.
A restore that could not finish no longer holds the only move slot for the
30-minute move timeout: one whose new copy stops moving for
`FELIX_SHARD_RESTORE_STALL_MS` (default two minutes) is dropped, and dropped
shards take turns at the slot. A restore of an empty shard is now seated, so a
cluster whose brokers registered a moment apart no longer stays on two of
three brokers. A `Quorum` cache's writes no longer stall for seconds after one
follower dies. Token delegation now takes only tokens minted for the
delegating gateway: token exchange accepts an RFC 8693 `actor_token`, and
gateways must send it on the exchanges whose tokens they delegate
(`FELIX_CONTROLPLANE_DELEGATE_UNBOUND_TOKENS=true` keeps the old behaviour
during an upgrade).

### Changed
- `POST /v1/tenants/{tenant_id}/token/exchange` takes an optional RFC 8693
  `actor_token` (with `actor_token_type`): a gateway's own `felix-controlplane`
  token holding `token.delegate` on the tenant. The broker token it mints, and
  every token refreshed from it, carries `may_act: {"sub": "<gateway>"}`. The
  refresh record keeps the actor as a Raft metadata version 6 field, so under
  the Raft store an exchange with `actor_token` is a `409` until every member
  is upgraded.
- An exchange whose `actor_token` does not verify for the tenant or lacks
  `token.delegate` answers `403` with code `actor_refused` instead of
  `forbidden`, and counts as `reason="actor_refused"` in
  `felix_controlplane_auth_rejected_total`. A gateway can now tell its own
  token being refused from a user without permissions, which stays `forbidden`.
- `POST /v1/tenants/{tenant_id}/token/delegate` refuses a subject token whose
  `may_act` does not name the caller. A token with no `may_act` is refused too
  unless `FELIX_CONTROLPLANE_DELEGATE_UNBOUND_TOKENS=true`. Gateways must send
  `actor_token` on the exchanges whose tokens they delegate.

### Fixed
- A restore of a shard whose log was empty, such as a cache used only for
  counters or one nothing had written to yet, was never seated: with nothing
  to ship, the leader never reported the new copy's position. It held the
  cluster's move slot until the 30-minute move timeout, so every other restore
  waited behind it. A cluster whose brokers registered a moment apart placed
  its shards on two of three brokers and stayed that way, and a `Quorum` cache
  on such a pair refused every write once either broker died (#1133). A
  follower of an empty log is now reported level at offset zero.
- A `Quorum` cache's writes stalled for seconds after one of its followers
  died, even with a majority alive: the leader shipped the counter log to
  every follower and waited for all of them before shipping the cache log,
  and again at the end of each pass. The counters now ride each follower's
  exchange, so a follower that does not answer holds neither mark (#1137).
- One restore that could not finish held the only move slot for the whole
  30-minute move timeout, so every other shard short of its replication
  factor stayed short (#1138). A restore whose new copy's reported position
  has not moved for `FELIX_SHARD_RESTORE_STALL_MS` (`shard_restore_stall_ms`,
  default two minutes, `0` waits for the move timeout) is now dropped as
  `stalled` and its slot goes to the next shard. Shards whose restores were
  dropped take turns at the slot, oldest attempt first, instead of the first in
  key order retaking it every time.
- Any holder of `token.delegate` could delegate any broker token of the tenant
  it got hold of, a stolen one included, and present it over its own
  certificate. Delegation now takes only tokens minted for the caller.

### Documentation
- The shared-connection docs said each user's limits kept one user at a limit
  from blocking the others. The users share a connection ceiling of four
  users' worth by default, so four at their limits can starve a fifth; the
  docs now say so, and a test covers the per-user publish byte budget and the
  ceiling over QUIC.
- `docs/security/rbac.md` says what `token.delegate` lets its holder do.

## [0.6.0-preview.4] - 2026-10-09

The fourth preview of 0.6.0, mostly fixes. A `Quorum` stream with a tight
retention bound could acknowledge a publish whose records no broker still
held; retention now stops at the commit offset on every replica, and that hold
survives a restart. A promoted cache or counter shard whose log fails to open
no longer opens unfenced. A consumer group's cursor no longer moves backwards
after a cancelled commit, and a late nack can no longer take a record from the
next consumer. An offload outage no longer fails durable logs at open, and
offload keys now start with the node id, so two brokers sharing a directory
cannot overwrite each other's copies. A shared connection's subscription and
publish limits now apply per identity, and a gateway can trade a user's token
for a delegated one carrying `act`, which subject binding accepts. A durable
`Quorum` stream with `majority_ack` and `lease_free_reads` finalized fails
over on its followers' word in about 5 s instead of waiting out the lease. A
subscriber that registers just as its shard moves is refused rather than left
attached to nothing, and a publish forwarded to a shard its new owner is still
fencing is held rather than refused. `felix-broker inspect segments` checks a
data directory offline and reports what startup would do. The docs site covers
felix-gateway and the projects built on Felix. The Rust API has breaking
changes, listed under Changed. `pip` will not install it without `--pre`.

### Added
- Failover on the followers' word (part of #1009). Each broker pings the
  leaders of the shards it follows (new internal kinds `Ping` 38 and `Pong`
  39, capability `PING`, `1 << 7`) and names in its heartbeat the ones that
  have not answered for `FELIX_LEADER_SUSPECT_AFTER_MS` (5 s; `0` turns it
  off). Once the fleet has finalized `majority_ack` and `lease_free_reads`,
  placement promotes a reported follower of a durable `Quorum` stream as soon
  as a majority of its set names the leader, without waiting for the leader
  to be marked down, so failover takes about 5 s instead of `L + margin`, and
  a leader cut off from its followers while still heartbeating is replaced
  too. The promotion keeps the set and fences as before. `Leader` streams and
  caches still fail over on the lease, and with the control plane down a dead
  leader is still not replaced. The heartbeat request gains an optional
  `suspects` list; the store gains `record_suspicion`/`list_suspicions`
  (Postgres migration `0024_node_suspicions`, Raft leader soft state).
  `run_heartbeat` and `membership::spawn` take the broker's `Suspects`.
  TLA+: `Suspicions` constant, `FelixShardSuspicion.cfg` (pass) and
  `FelixShardSuspicionLease.cfg` (violates `AtMostOneServing`).
- `felix-broker inspect segments <data-dir> [TENANT/NAMESPACE/NAME/SHARD]`
  (part of #1077): a broker's data directory read from disk, by the broker
  binary without starting a broker; it binds nothing and reads no
  configuration. For every shard of every store (streams, `caches/`,
  `groups/`, `dead-letters/`, `counters/`) it lists the segments, checks every
  record's checksum and each index against one rebuilt from its segment, and
  gives the verdict startup would reach: clean, repair (and what it would cut
  or remove), or refuse (and the segment and byte). Strictly read-only: files
  are opened for reading and nothing is created, cut, removed or re-indexed.
  `--repair-checksum-tail`, `--index-spacing` and `--verify-all-on-open` match
  the broker's settings, `--kind` narrows to one store, `--segments` lists
  every shard's segments and `--json` prints one line per shard. It exits 0
  when every shard would open as it is, 6 when startup would repair one, and 7
  when it would refuse one or a record fails its checksum. Diagnosing a
  cluster covers a broker that will not start, on Kubernetes, Docker and
  Podman, and on a copy. Decoding records offline (`inspect records`) comes
  next.
- A cache shard's compaction pass now writes its key index to `keys.idx` in
  the shard directory, and an open loads it and replays only the log past it
  instead of the whole log (part of #1073). The snapshot is checked against
  the log (CRC-32C, the offset range it covers, the checksum of the last
  record it saw) and ignored for a full replay when anything disagrees; a log
  truncation and `forget_index` remove it. Memory is unchanged: the index is
  still held whole in memory. Format in `docs/storage-format.md`.

### Changed
- `FELIX_BROKER_PUBLISH_CONN_INFLIGHT_BYTES` and
  `FELIX_MAX_SUBSCRIPTIONS_PER_CONN` are now per identity (tenant and token
  subject) on a connection, which for a plain client is the whole connection.
  Two new settings cap a connection across its identities:
  `FELIX_BROKER_PUBLISH_CONN_TOTAL_INFLIGHT_BYTES` (default four times the
  per-identity budget, at most `FELIX_BROKER_PUBLISH_INFLIGHT_BYTES`) and
  `FELIX_MAX_SUBSCRIPTIONS_PER_CONN_TOTAL` (default four times the
  per-identity cap), also settable in the config file. Startup refuses either
  below its per-identity value. A subscription past the connection's ceiling
  is refused with `max subscriptions per connection exceeded across
  identities`.

- `Client::group_nack` and `ClusterClient::group_nack` in felix-client take the
  `GroupRecord` instead of its offset, and send `record.attempts` to a broker
  advertising `FEATURE_GROUP_CLAIM_CONTROL`. The Python `group_nack` takes the
  `GroupRecord` and the Node `groupNack` takes the record (any object with
  `offset` and `attempts`). felixctl's `group nack` sends the attempt count of
  a `SHARD:OFFSET:ATTEMPTS` claim with or without `--delay-ms`.
- felix-storage: `OffloadTarget::LocalDir` is now `LocalDir { dir, node }`,
  and `LogConfig::validate` refuses a node id that is not one path segment
  (letters, digits, `-`, `_`, `.`, not starting with `.`). In
  felix-broker-service, `DurableStorageConfig::stream_log` takes the cluster
  node id and returns a `Result` (#1109).
- Startup recovery of a shard now plans every write before it makes any
  (`plan_recovery` in felix-storage's `disk_log/recovery/plan.rs`), then makes
  them in the same order as before. What recovery does is unchanged; the plan
  is what `felix_storage::inspect` and `felix-broker inspect segments` report.
  An I/O error while planning now stops before any repair is written, where it
  used to stop partway. The `segment_recovery` fuzz target also checks that
  plan and recovery agree.

### Fixed
- A publish forwarded to a moved shard's new owner while it was still fencing
  the replicas was refused as `not_ready` instead of held, so a planned move or
  shutdown handoff whose fence took longer than the forwarding broker's retries
  could refuse a publish (#1120). The owner now holds it until the shard
  serves, as it already did for a publish sent to it directly.
- A subscription or cache watch that registered just after a lease lapse,
  deposal or release ended its shard's readers is now refused instead of being
  left attached to a shard the broker no longer serves, where it got nothing
  and never heard the shard moved (#1117). The broker checks again after
  registering, and a broker deposed at a shard's generation now refuses new
  readers of it even while its lease holds.
- A retention sweep after a restart could delete records above a `Quorum`
  shard's commit offset, on an idle leader or a follower cut off from its
  leader, until replication reached the shard again (#1109). The hold at the
  commit offset is now kept in the shard's `replica` file (a flag in what was
  a reserved field, which older builds ignore) and restored at open, before
  retention starts. A stream or cache raised to `Quorum` is held as the
  broker applies the change, not from the first replication pass. A leader
  whose shard has no followers left lifts the hold, and so does a broker with
  neither membership nor a peer transport, at open, since nothing there
  advances a commit offset. In felix-storage and felix-broker,
  `hold_retention_at_commit` is now async and returns whether the change was
  written; felix-storage adds `LogConfig::retention_hold`,
  `DiskLogProvider::set_stream_retention_hold` and
  `StorageApi::set_retention_hold`.
- A consumer-group commit cancelled after it handed its write to a task, but
  before that task first ran, could still let the next commit read the old
  cursor and move the group backwards (part of #1109; the case #1097 left
  open). A log-backed cache put or delete that checks no condition now marks
  its key in flight before it spawns the write, so a settled read waits for it.
- A plain nack can no longer take a record from the consumer it was handed to
  next (part of #1109). `group_nack` names the delivery by its attempt count,
  as `group_nack_after` does, so a late one is refused with `stale_claim`.
- Two brokers offloading to one directory could write the same object key,
  because keys held only the shard directory name, which every replica of a
  shard shares, so one broker could replace a copy the other had recorded
  (#1109). Keys now start with the node id:
  `<node id>/<shard directory>/<base>-<segment id>.segment`. The node id is
  `FELIX_NODE_ID`, or, on a broker without one, an id generated once and kept
  in `node-id` under `FELIX_DURABLE_STORAGE_DIR`.
  Copies made by 0.6.0-preview.3 keep their old keys, which their manifest
  entries still name.
- One client acting for many users over a shared connection
  (`Client::with_identity`) no longer lets one user starve the rest (part of
  #1098). The broker's subscription cap (`FELIX_MAX_SUBSCRIPTIONS_PER_CONN`)
  and publish byte budget (`FELIX_BROKER_PUBLISH_CONN_INFLIGHT_BYTES`) now
  apply per tenant and token subject on a connection, so one user at either
  limit is refused or slowed while the others keep their room. A user's share
  is dropped once nothing of theirs is open or in flight on the connection. A
  client that authenticates every stream as one identity sees the same limits,
  refusals and frames as before.
- Subject binding (`FELIX_TLS_CLIENT_CERT_BIND_SUBJECT`) refused every user's
  token a gateway presented over its own certificate (part of #1098). The
  control plane has a new RFC 8693 token exchange,
  `POST /v1/tenants/{tenant_id}/token/delegate`: a caller holding the new
  `token.delegate:tenant:{tenant_id}` permission trades a user's broker token
  for one with the same subject, no wider permissions and no later expiry, and
  `act: {"sub": "<caller>"}`. The broker binds such a token to a certificate
  issued to its actor, on QUIC and Kafka SASL alike; a token without `act`
  binds only to its subject, as before. `token.delegate` is never put in a
  broker token, so brokers that predate it are unaffected.
- The docs said a delegated identity had its own publish budget when only the
  client's was per identity; they now describe what the broker enforces.
- An in-memory cache's versions restarted at 0 with the broker, so a
  `cache_put_if` or `cache_delete_if` holding a version read before a restart
  could apply against a value written after it (#1098). Versions now start
  each run at the wall-clock time in microseconds. Log-backed caches were
  not affected: their versions are log offsets.
- A late nack can no longer take a record from the consumer it was handed to
  next (#1098). `group_nack` takes an optional `attempts` that names the
  delivery, as on `group_extend`, and is refused with `stale_claim` once that
  claim has lapsed or the record has gone out again. Without it, a delayed
  nack arriving after a redelivery parked the new delivery behind its delay.
  Left out at `0`, so a nack that does not name a delivery is the frame it
  always was; a broker that predates the field ignores it. felix-client's
  `group_nack_after` now takes the `GroupRecord` rather than its offset (on
  `Client` and `ClusterClient`), and sends `attempts` to a broker advertising
  `FEATURE_GROUP_CLAIM_CONTROL`. felixctl sends it for a `nack --delay-ms`
  claim given as `SHARD:OFFSET:ATTEMPTS`. In felix-broker,
  `GroupReader::nack_after` takes the attempt count to check and nacks at once
  for a zero delay.
- `felixctl` saved its config through a temporary file with a predictable
  name, opened without `O_EXCL`, so a symlink planted at that path in a
  shared directory was followed and the target overwritten (#1098). The
  temporary file now gets a random name and is created exclusively,
  owner-only on Unix, before it is renamed over the config.
- A first segment whose header and records had all been zeroed was deleted at
  startup as a segment whose creation never finished, and the log came back
  empty (part of #1098). Creation syncs the header before anything appends,
  so only a file no longer than a header can be an unfinished creation.
  Recovery now refuses a longer one as corruption.
- Retention could acknowledge a `Quorum` publish for records no broker held
  (#1094). With both followers of a shard down, a tight retention bound
  deleted records only the leader had, including ones publishes were still
  waiting on. The followers came back below the leader's new base, were
  rebuilt there, and their answers moved the quorum mark over the deleted
  records. Retention and compaction's head trims now stop at the commit
  offset on every replica of a `Quorum` shard, and the leader will not
  bootstrap or rebuild a follower at a base above it. A stream whose
  followers are down can therefore grow past its retention bound until a
  majority is back. `DiskLog::hold_retention_at_commit` and
  `StreamLog::hold_retention_at_commit` are new.
- A consumer group's cursor can no longer move backwards after a cancelled
  commit (#1097). The cancelled commit's write still finished on its own task,
  but the next commit read the position from before it and wrote over it. A
  commit now waits for a write to the cursor that is still applying. Finishing
  a redrive had the same race against a cancelled return to dead and could
  drop the dead letter; it waits the same way.
- A missing or read-only offload directory no longer fails every durable
  stream log at open. The directory is opened by the offload pass, which
  reports a failure through `felix_storage_offload_failures_total`, the new
  `felix_storage_offload_failing_logs` and `felix_storage_offload_held_bytes`
  gauges and a backed-off log line, and retries on the next tick. Retention
  still never deletes a segment without a recorded copy, so an outage grows
  local disk; deletion resumes once the directory is back (#1096).
- A promoted cache shard whose cache log or counter log failed to open (the
  shard closing, too many open files, a failed recovery) opened on the lease
  without a fence, even once caches acknowledge by their followers and the
  lease no longer stops the old leader. It now stays closed and the next pass
  tries again (#1095).

### Documentation
- The docs said an in-memory cache's versions never repeat across a restart.
  They can if the clock steps back across the restart or the last run averaged
  more than one write per microsecond; `docs/protocol.md` and the cache page
  now say so (#1109). That cache runs only on a broker with no data directory,
  so there is nowhere to record where its counter stopped.
- The docs site documents felix-gateway, the WebSocket relay that lets
  browsers use Felix, under Clients, and has a Built on Felix section for
  felix-canvas, felix-webhook-relay and felix-arena that says which Felix
  features each one uses and what it relies on Felix to guarantee.

## [0.6.0-preview.3] - 2026-10-08

The third preview of 0.6.0. felixctl now manages a cluster as well as using
it: it creates, changes and deletes tenants, namespaces, streams and caches,
works consumer groups, counters and RBAC rules, and shows a shard's or a
subscriber's live state with `felixctl inspect`. It installs with Homebrew.
Every change of a shard's leader is fenced, and replicas keep a ballot with
each generation they accept. Sealed segments can be copied to an object store
before retention deletes them, the first step toward tiered storage.
`felix-capi` adds a C ABI over the Rust client, the base for Go and C# SDKs.
Caches gain conditional writes and key-scoped grants, and a client can read a
bounded range of a stream. Development works with Docker or Podman. Several
move, failover and lease-timing bugs are fixed. The Rust API has breaking
changes, listed under Changed. `pip` will not install it without `--pre`.

### Added
- A Homebrew formula for felixctl: `brew install getfelix/tap/felixctl` on
  macOS and Linux, with completions and man pages (#1005). `release.yml`
  writes it from each release's archive checksums and pushes it to
  `<owner>/homebrew-tap` when `PUBLISH_HOMEBREW` is `true`, using the
  `HOMEBREW_TAP_DEPLOY_KEY` secret (a write deploy key on the tap); dry runs keep it as an artifact and nightlies
  skip it.
- `felixctl inspect subs` and the `subscriptions_list` request (part of
  #1077). A broker advertising `FEATURE_INSPECT` now also answers
  `subscriptions_list` with `subscriptions_list_info`: one page of the
  subscriptions it serves, each with its stream and shard, subscriber and
  subscription ids, connection id, client address and principal, overflow
  policy, queue depth and capacity in batches, records dropped, position and
  the shard's tail. The filter narrows by tenant, namespace, stream, shard,
  principal, or to subscriptions that have dropped records. A page is 100 by
  default and at most 1000, and a cursor of shard and subscriber id continues
  it. It needs `node.view:cluster:*`. The broker reads each shard's fanout
  snapshot and never touches a queue. On the delivery path, a subscriber's
  receiver now stores one past the offset of each batch it takes (a relaxed
  store), and a drop adds to a per-subscriber count beside the existing
  metric. felixctl asks every broker, or only `--node`, and prints one table
  or one JSON line per broker, with `--principal`, `--dropping`, `--limit` and
  `--cursor`. felix-broker adds `Broker::list_subscriptions`,
  `SubscriberStats`, `SubscriberOwner` and `Subscription::set_owner`;
  felix-client adds `Client::list_subscriptions` and `SubscriptionsPage`, and
  its inspect calls now report a broker's `unsupported` answer as such.
  Diagnosing a cluster covers a subscriber missing records and one falling
  behind.
- Stream logs can copy their sealed segments to an object store before
  retention deletes them, the first part of tiered storage (#172). Off by
  default; `FELIX_DURABLE_OFFLOAD_DIR` turns it on, and the only backend is a
  directory, through the `object_store` crate's local filesystem backend. A
  pass on the retention timer uploads each sealed segment, reads it back to
  check size and CRC-32, and records it in a per-shard `offload.manifest`,
  fsynced. Retention then deletes only recorded segments, so a crash at any
  step leaves the local segment or a recorded copy. Recovery accepts a gap in
  the local chain when the manifest covers it. Nothing reads the copies yet: a
  read below the local head is still `Trimmed`. New metrics
  `felix_storage_offload_segments_total`, `felix_storage_offload_bytes_total`
  and `felix_storage_offload_failures_total`. Breaking for code that builds
  felix-storage's `LogConfig` without `..Default::default()`: it gains
  `offload`.
- `felixctl inspect shard` and the `shard_inspect` request (part of #1077).
  A broker advertising `FEATURE_INSPECT`, the first bit of the extended
  feature word (`server_features_hi` `0x1`), answers `shard_inspect` with
  `shard_inspect_info`: its own view of one shard, with its phase and
  generation, whether it serves and why not (`opening`, `fencing`, `failed`
  with the open error, `draining`, `lease_lapsed`, `not_assigned_here`,
  `behind_generation`), which replicas took a promoted leader's fence and
  how many attempts it has made, its lease, tail and commit mark, and as
  leader each follower's next offset, lag and state. It needs
  `node.view:cluster:*` and may name any tenant. The answer is read from
  snapshots the lifecycle and the replication driver publish (the new
  `felix_replication::status::ShardStatusBoard`), so it takes neither's lock
  and opens no log. felixctl asks the leader and every replica and prints a
  table, or one JSON line per shard with `--json`; a broker that cannot be
  reached is listed as unreachable. felix-client adds
  `Client::inspect_shard` and `Client::supports_inspect`. A new docs page,
  Diagnosing a cluster, goes through shard, replication, subscriber, auth
  and startup problems by symptom.
- `felix-capi`, a C ABI over the Rust client and the base for the Go and C#
  SDKs (part of #618). It builds `libfelix` as a shared and a static library
  with a cbindgen header checked in at `crates/sdk/felix-capi/include/felix.h`,
  and covers connect, publish and a polled subscribe (`felix_client_connect`,
  `felix_client_publish`, `felix_client_subscribe`,
  `felix_subscription_next_event`). Handles are opaque with a free function
  each, every call returns a status code whose classes match the other SDKs,
  the message for a failure is per thread (`felix_last_error_message`), panics
  never cross the boundary, and each client owns its Tokio runtime. A test
  fails while the header is stale, and CI runs a C program against the
  conformance fixture. Not published to crates.io.
- Replicas keep a ballot with each accepted generation (part of #1009): the
  leader they accepted it from, by the node id its `Hello` gave. At that
  generation a replica refuses a fence, a batch, a bootstrap, a rebuild or a
  tail fetch from any other node with `FencedEpoch`, and a broker will not
  lead a generation it already accepted from another node. The ballot is a new
  `ballot` file in the shard directory, fsynced before anything from that
  leader is answered and read back on open; builds without ballots ignore it,
  so rolling back still opens the shard. A new internal capability, `BALLOTS`
  (`1 << 6`), is offered with the fence, and `FELIX_INTERNAL_FENCE=false`
  turns ballots off with it. Nothing changes while the control plane names
  every leader, since it never names two at one generation; this is the
  safety layer replica elections will need. The TLA+ model gains `Ballots`,
  `Elections` and `OneLeaderPerGeneration`, with `FelixShardElect.cfg` and
  two configurations that must fail: `FelixShardElectNoBallot.cfg` (two
  leaders at one generation) and `FelixShardElectStaleSet.cfg` (a replica
  standing on a set it has left). Breaking for callers of felix-storage's
  `DiskLog::accept_generation` and felix-broker's
  `StreamLog::accept_generation`, which take the leader, of felix-replication's
  `ReplicaHandler` entry points, which take the sender, and for code matching
  `GenerationCheck`, which gains `Promised` and is no longer `Copy`.
- `felixctl group` and `felixctl counter` (#1005). `group create|describe|seek|rm`
  manage a consumer group on every shard of a stream, or on `--shard`.
  `group poll` claims records and prints each with its claim,
  `SHARD:OFFSET:ATTEMPTS`, which `group ack`, `nack` (with `--delay-ms`),
  `extend` and `dead-letters add` take. `group dead-letters ls|redrive|discard`
  work the dead-letter list. `group rm`, `dead-letters discard` and a `seek`
  that moves a cursor back over finished records ask `[y/N]` at a terminal and
  need `--yes` elsewhere. `counter get|add` read and add to counters. All go
  through `ClusterClient`. felix-client now re-exports `GroupRecord`, which
  `group_extend` takes.
- Nightly TLC simulation of long random walks over replica-set changes
  (#934). `FelixShardWalkSpares`, `FelixShardWalkMoves` and
  `FelixShardWalkHandoff` lift the bounds the exhaustive configurations
  stop at (time to 40, six writes, six moves) and sample traces up to 300
  steps; each has a negative twin that must find its violation within the
  budget. `scripts/check_tla.sh --simulate` (`task tla:walk`) runs them,
  and `tla-walk.yml` runs them nightly and uploads TLC's trace on a
  failure. `Tick` in `FelixShard.tla` enumerates clocks over the drift
  window only, with the same states.
- felixctl writes to the control plane (part of #1005). `tenant`, `namespace`,
  `stream` and `cache` gain `create` and `rm`; `stream set` changes
  consistency, delivery, durability and retention, keeping a retention bound
  not given, and `cache set` the display name; each prints what changed.
  `node drain` and `node deregister`, `shard move NAME SHARD --to NODE` (with
  `--dry-run` and `--cache`) and `shard move cancel`, and `placement pause`,
  `resume` and `abandon` drive placement. Deletes, drains and deregistrations
  ask on a terminal and need `--yes` anywhere else, stopping with status 2
  without it; `placement abandon` never asks and always needs `--yes`.
- `felixctl rbac policy ls|add|rm` and `felixctl rbac grouping ls|add|rm` list,
  grant and revoke the current tenant's RBAC policies and role assignments
  through the control plane (#1005). `policy add` checks the object against
  the RBAC grammar first, including cache key and key-prefix objects and their
  `cache.read`/`cache.write`-only rule, and stops with status 2 and the reason;
  action names and delegation scope are left to the control plane, whose
  refusal is printed with status 4. `rm` asks on a terminal and needs `--yes`
  elsewhere, and exits 5 when the rule does not exist. `felix-cluster` adds
  `Credentials::rbac_admin_token`.
- A subscriber can choose its own broker-side queue capacity on a broker
  advertising `FEATURE_SUBSCRIBE_QUEUE` (`0x4000_0000`) (#1019). `subscribe`
  takes an optional `queue_capacity`, counted in published batches; the broker
  clamps it to `1..=FELIX_SUBSCRIBER_QUEUE_CAPACITY_MAX` (new, default 4096)
  and echoes the grant as `queue_capacity` on `subscribed`. A subscribe
  without it, and the answer, are byte-identical to before. The overflow policy
  stays the stream's: a subscriber that could choose `Block` could stall every
  publisher on its shard. felix-client adds
  `ClientConfig::broker_sub_queue_capacity` and `Subscription::queue_capacity`;
  felix-broker adds `Broker::subscribe_sized` and
  `Broker::subscribe_from_sized`. `ClientConfig` gains a public field, so code
  building it with a struct literal must set it.
- One Rust `Client` can act for many users over the same connections (#969).
  `Client::with_identity(tenant_id, token_provider)` and
  `Client::with_identity_token` return a client that shares the parent's
  connections and authenticates every stream it opens with the user's token,
  so the broker checks each user's publish, subscribe, cache and group
  requests against that user's grants alone. It opens one publish and one
  cache stream and no connections. One user's token expiring or being revoked
  stops only that user's streams. No wire change: the broker already
  authenticates per stream. A refused publish or cache request still ends the
  stream it came on, so a gateway should build a new identity after one.
  `ClusterClient` does not offer it yet.
- A write can be made only at the offset its writer expects, on a broker
  advertising `FEATURE_PUBLISH_CONDITIONAL` (`0x1000_0000`) (#1017).
  `publish_if` appends a batch only if it would start at `expected_offset`, the
  shard's next; `commit` takes the same optional `expected_offset` as a
  compare-and-set on the whole shard. The check is made where the log assigns
  offsets, under the same lock, so of two writers at one offset exactly one is
  written. A refusal is `publish_refused` with the new `offset_mismatch` reason
  and the shard's tail; it writes nothing, consumes no offset and holds up no
  later publish. The tail counts a new leader's generation-start record, so a
  writer's expected offset goes stale on failover. Served by the shard's
  leader only: a non-leader answers `not_leader`. An in-memory stream refuses
  it. A commit without `expected_offset` is byte-identical to before.
  `publish_if` is charged against the tenant's publish quota and the ingress
  byte budgets like any acked publish, and refused over quota the same way.
  felix-client adds `publish_if` and `commit_if` on `Client` and
  `ClusterClient`, answering `ConditionalWrite`; felix-storage adds
  `DiskLog::append_claimed_at`, and felix-broker `Broker::claim_publish_at`,
  `publish_batch_at` and `commit_to_handle_at`. Per-key version
  preconditions are #1051.
- A second feature word for when the `u32` feature set runs out (#1055).
  `FEATURE_EXTENDED` (`0x8000_0000`) in `client_features` or
  `server_features` says the peer sends and reads `client_features_hi` /
  `server_features_hi`. A peer sends the marker and the word only when it
  knows a feature there, and a broker answers with its word only to a client
  that set the marker, so every existing frame is unchanged. No feature uses
  the word yet. felix-wire adds `FEATURE_EXTENDED`, `KNOWN_FEATURES_HI`,
  `offer_features`, `answer_features` and `peer_features_hi`. Breaking for
  code that builds `Message::Auth` or `Message::AuthOk`: both have a new
  field.
- A client can read a bounded range of a durable stream and stop (#1018). A
  broker advertising `FEATURE_STREAM_READ` (`0x2000_0000`) answers
  `stream_read` (shard, `from`, optional `end`, `max_records`, `max_bytes`)
  with `stream_records`: one page of committed records and the `next_offset`
  to continue from, which steps over generation-start records. No subscriber
  is registered and the read never waits. A page stops at the committed mark
  on a `Quorum` shard and, under `FsyncMode::OnCommit`, at the durable offset,
  and is capped at `FELIX_DURABLE_MAX_RECORDS_PER_READ` records and 4 MiB of
  payload. A `from` below retention or past the tail gets
  `subscribe_cursor_error`. Needs `stream.subscribe`; only the shard's leader
  answers. In felix-client, `Client::read` and `ClusterClient::read` return a
  `StreamPage`; felix-broker has `Broker::read_range`. Frames to clients that
  do not send the request are unchanged. An `end` on `Subscribe` is tracked
  in #1053.
- A consumer can manage its own claims on a broker advertising
  `FEATURE_GROUP_CLAIM_CONTROL` (`0x800_0000`) (#974). `group_extend` keeps a
  claim standing while the work goes on, answered with `group_extended`; it
  names the delivery by `offset` and `attempts`, so once the claim lapses and
  the record goes out again it is refused with `stale_claim`. `delay_ms` on
  `group_nack` makes the record owed only after a delay, holding a place under
  the in-flight cap until then. `group_dead_letter` lists a record as a dead
  letter and finishes it, written to the dead-letter log first as when the
  broker gives up, so `group_redrive` works on it. `visibility_ms` on
  `group_poll` sets how long that poll's claims stand. All need
  `group.consume`. Durations are capped by the new
  `FELIX_GROUP_MAX_VISIBILITY_MS` (12 hours, never below the visibility
  timeout). Both new fields are left out at zero, so nacks and polls that do
  not use them are byte-identical to before. A group's in-flight state is no
  longer evicted while a claim stands. felix-client adds `group_poll_with` and
  `GroupPollOptions`, `group_extend`, `group_nack_after`, `group_dead_letter`
  and `supports_group_claim_control` on `Client` and `ClusterClient`, and
  `extend`, `nack_after` and `dead_letter` on `ShardedGroup`. Breaking for
  callers of felix-broker's `GroupReader::poll_below`, which takes the claims'
  visibility, and for code matching felix-wire's `GroupPoll` and `GroupNack`,
  which gain fields.
- Streams and caches can be created together, all or none (#967).
  `POST /v1/tenants/{t}/namespaces/{ns}/resources` takes up to 256 stream and
  cache create bodies and writes the new ones in one Postgres transaction or
  one Raft log entry. A missing permission, an invalid item, a name given
  twice, or an item that already exists with a different configuration fails
  the whole batch and creates nothing. An item that already exists as asked is
  reported `unchanged`, so a batch can be sent again after a failure. Under
  Raft this is metadata level 5; the endpoint answers `503` until every
  control-plane member runs a release that has it.
- Cache grants can name a key or a key prefix (#966). A fourth segment on a
  cache object, `cache:{tenant}/{ns}/{cache}/{key}` or `.../{prefix}*`, limits
  `cache.read` or `cache.write` to that key, or to keys starting with the
  prefix (a plain string prefix: `user:1*` covers `user:10`). The broker checks
  get, put, delete, conditional writes, counters and key watches against the
  key, a prefix watch against its prefix, and a forwarded op again at the
  owner. Grants without a key segment still cover the whole cache. The control
  plane refuses a key with `*` anywhere but the end, a bare `*`, a wildcard
  namespace or cache under a key, and any other action on a key object; token
  exchange narrows a whole-cache grant to a key hint. No wire change. Mixed
  versions fail closed: an older broker refuses requests a key grant would
  allow. `felix-authz` adds `PermissionMatcher::allows_cache_keys` and
  `CacheKeys`; the control plane's `ParsedObject::Cache` gains a `key` field.
- Token exchange can narrow by action and resource pairs (#968).
  `permissions: ["stream.subscribe:stream:t1/ns/a", "stream.publish:stream:t1/ns/b"]`
  narrows each pair on its own against the grants with exactly that action,
  where `requested` and `resources` apply every action to every resource. It
  never widens what RBAC grants. It must be sent with `"requested": []` (a
  `400` otherwise), so a control plane that predates the field refuses rather
  than minting full rights, and the refresh record stores the same `[]` for
  the same reason. Refresh keeps the pairs, and the dev-token route accepts
  them too. Under the Raft store the field is metadata version 5: an exchange
  with pairs is a `409` until every member reports it.
- Delivered events and group records can carry the record's append time, and
  a client can look up an offset by time (#975). A subscriber that offers
  `FLAG_EVENT_BATCH_TIMESTAMPS` (`0x4000`) gets a `u64` of microseconds before
  each event on batches from a durable stream, the same live and on replay. A
  broker advertising `FEATURE_RECORD_TIMESTAMPS` (`0x400_0000`) answers
  `offset_for_time` with `offset_value`: the first offset on a shard appended
  at or after a time, found by the binary search the Kafka listener's
  `ListOffsets` now shares through `StreamLog::offset_for_time`. A client that
  offers the feature gets `timestamp_micros` on group records. Nobody else's
  frames change, and no storage format changes. In felix-client, set
  `ClientConfig::timestamps` and read `Event::timestamp_micros`; call
  `Client::offset_for_time` and subscribe at the answer. Times are the clock of
  the broker that led when the record was written, and replicas keep them
  (#1045). Breaking for callers of
  felix-broker's `StreamLog::begin_append`, `begin_append_marked` and
  `continue_batch`, which now take the batch's `timestamp_micros`; felix-wire's
  `EventBatchMeta`, `EventBatch`, `SharedEventBatch` and `GroupRecord` gain a
  field.
- `felix-loadgen --scenario subscribe` (#980): subscribers only, at the live
  tail, counting deliveries for `--duration-secs` while another generator
  publishes. `--fanout` subscriptions are spread over `--concurrency` cluster
  clients, every shard of a sharded stream is read, and the run reports
  delivered events and `delivered_throughput_msg_s`, offset gaps (records
  dropped) and, with `--stamp-send-time`, delivery latency. It reports no
  publish throughput, since it publishes nothing. `ingest --stamp-send-time`
  writes the wall-clock send time into each payload's first 8 bytes for it;
  that latency compares two machines' clocks, so it needs them in sync.
- Nightly builds. `nightly.yml` builds the newest green commit on main through
  `release.yml` once a day, smoke-tests the images with a publish and
  subscribe, and publishes to GitHub only: images as `nightly` and
  `nightly-YYYYMMDD` on GHCR, and the binaries, wheels and Node addons on a
  rolling `nightly` pre-release. `release.yml` can now be called as a reusable
  workflow.
- Delivered events can say who published them (#1010). A subscriber that
  offers `FLAG_EVENT_BATCH_PUBLISHER` (`0x2000`) gets the principal (the
  token's `sub`) on each event batch, and a group consumer that offers
  `FEATURE_GROUP_PUBLISHER` (`0x80_0000`) gets it as `publisher` on each
  record. Nobody else's frames change. In felix-client, set
  `ClientConfig::publishers` and read `Event::publisher`. A durable stream
  stores the principal with each record (storage format v6, a byte-length
  trailer on the body), and replication ships it, so replay, promoted replicas
  and consumer groups report the same value. Storing it is off until enabled:
  finalize the `publisher_principal` fleet feature in a cluster, or set
  `FELIX_RECORD_PUBLISHERS=true` on a single broker. Either is one-way for the
  data directory, since an older broker cannot open a v6 segment.
- A consumer group has a lifecycle. `group_seek` moves a group's cursor on one
  shard to `earliest`, `latest` or an offset, backwards or forwards; with
  `if_new` it creates the group there and leaves an existing one alone.
  `group_describe` reports the committed cursor, the shard's committed tail, and
  what the group has in flight and owed; `group_delete` removes the cursor and
  dead letters. Advertised as `FEATURE_GROUP_ADMIN` (`0x100_0000`). Seek and
  delete need `group.manage`, describe needs `group.consume`. A seek voids the
  claims standing when it lands, so a late ack cannot move the new cursor or
  finish a record the group now owes. felix-client adds `group_create`,
  `group_seek`, `group_describe` and `group_delete` on `Client` and
  `ClusterClient`, and `ClusterClient::group_*_stream` to make the call on
  every shard of a stream. (#973)

- Cache shards are fenced on promotion like stream shards. A promoted cache
  leader fences a majority of the replica set on the cache log, then on the
  counter log, takes the furthest ahead of each by (last generation, length),
  and writes a generation-start record on each before it serves; with
  `generation_start` finalized, the cache and counter marks count only past
  their own log's record. A new internal capability, `CACHE_FENCE` (`1 << 4`),
  says a peer answers `Fence` and `ReplicateFetch` for the counter log and
  reads labelled cache and counter batches; a cache shard is fenced only when
  every replica offers it, and opens on the lease otherwise. A failover of a
  `Quorum` cache keeps its replica set, the dead leader in it, as a `Quorum`
  stream's does. The new `fenced_caches` fleet feature, finalized with
  `majority_ack` and `generation_start`, has replicated `Quorum` caches
  acknowledge puts, deletes and counter adds on their followers' answers
  without the report or the lease, and never open a promoted cache shard on
  the lease. Upgrade the control plane before finalizing it. Model-checked in
  `FelixShardFencedCache.cfg`. (#933)

- Conditional cache writes. `cache_put_if` stores a value only if the key is
  absent or at a given version, and `cache_delete_if` removes it only at a
  given version; both answer `cache_condition_result` with whether the write
  was made and the key's version. A get's `cache_value` carries the version
  for a client that offered the bit. The condition check and the write are
  atomic per key, including against a write to the key still waiting on its
  fsync. Negotiated as `FEATURE_CACHE_CONDITIONAL` (`0x200_0000`); forwarded
  between brokers as a new internal kind that an older owner refuses rather
  than applying unconditionally. felix-client and `ClusterClient` gain
  `cache_put_if`, `cache_delete_if` and `cache_get_versioned`. (#976)

### Changed
- Containers run under Docker or Podman. `scripts/container_engine.sh` picks
  the engine (`CONTAINER_ENGINE`, else whichever of `docker` and `podman`
  answers) for `task test`, `task coverage`, `task pg:*` and `task
  tla:check`; the kcat tests read the same variable and run
  `host.containers.internal` under Podman. Dockerfiles, the control plane's
  compose file and the docs name images fully qualified
  (`docker.io/library/...`). A new docs page, Docker or Podman, covers setup
  and the differences. `felix_cluster::ports::docker_host` is now
  `felix_cluster::container::host`.
- `felix_replication::promotion::Outcome::Pending` is a struct variant
  carrying `why` and `took`, the replicas that took the fence in that
  attempt, and `driver::Published` gains `status`. `ShardLifecycle::open_failed`
  takes the error. `felix_wire::KNOWN_FEATURES_HI` is now `FEATURE_INSPECT`,
  so felix-client sets `FEATURE_EXTENDED` and sends `client_features_hi` in
  its `auth`; an older broker ignores the field.
- Every change of a shard's leader is fenced, not only a promotion (part of
  #1009). A move's cut-over, a failover that names a move's destination, a
  cancelled move's hand-back, and a generation of a shard its leader serves
  that skips one (a promotion elsewhere that the broker only saw coalesced
  away) now wait in `fencing` until a majority of the replica set takes the
  new generation, and take the answer furthest ahead, before they serve. The
  generation right after one the leader serves (a move's staging or a
  follower replacement step) still opens at once: nobody led in between. Each was a generation the control
  plane picked from its own view, opened at once; a leader it did not know
  about, from a second planner or a later replica election, could keep
  writing beside it. A write that reaches the broker while it fences is held,
  within `FELIX_SHARD_MOVE_HOLD_MS`, rather than refused. The lease fallback
  is unchanged: when a replica does not offer the fence the shard opens on
  the lease as before. `felix_broker_promotions_opened_total{path}` now counts
  every new leadership, not only promotions. The TLA+ model gains `FenceEveryChange`, with
  `FelixShardElectHandoff.cfg` (passes; an hour, so nightly),
  `FelixShardElectHandoffLeaders.cfg` (the same without a write, per PR) and
  `FelixShardElectHandoffUnfenced.cfg` (an unfenced cut-over opens a second
  leader at an elected generation). The CI model check now runs on seven jobs, filled
  by each configuration's measured time, to stay under the hour.
- A publish acknowledged on commit is answered by the task that sees it
  commit (#926). The commit task, or the executor for an in-memory write, puts
  the ack straight onto the control stream's writer queue, instead of
  completing a oneshot that a per-stream ack-waiter task awaited under a
  per-publish timer. The ack timeout is now one deadline sweep per control
  stream, and the writer sends every answer already queued in one write. An
  ack is still never sent before the publish is durable under the stream's
  fsync mode, a pipelining client still gets answers in request order, and a
  failed, dropped or timed-out publish still gets its error. Not yet measured;
  numbers come from an Azure `nats-latency.sh` run. The test-only subscriber
  `event_writer` is removed; its byte-cap test moved onto the lane feeder.
  `felix_broker_ack_waiter_queue_full_total` is gone with the waiter queue.
- A plain `Client` spreads one stream's shards over its connections, as a
  `ClusterClient` already did (#724). Its publishers learn a stream's width
  from the broker on the first keyed publish to it (`StreamShards`, one round
  trip, kept for the client's life) and put each shard on a publish stream of
  its own, placed on the least-loaded connection, so one client's hot
  multi-shard stream no longer rides one connection and one listener. Order is
  kept per shard: every publish a client makes to one shard still goes through
  one writer and one QUIC stream. Unkeyed publishes are shard 0, so a stream
  published without keys, or a single-shard stream, stays on one stream for
  total order. A stream whose width cannot be learned keeps all its keyed
  publishes on shard 0's stream. The writer for a key always comes from the
  width the client keeps, never from a caller's own shard, so plain
  publishes, a `ClusterClient` and an idempotent producer through one client
  share a key's writer even if they disagree about the width. The kept width
  is dropped when a publish is refused with `not_found`, so a stream deleted
  and created with another width is routed by its new width. A
  `ClusterClient` now asks each broker it publishes keyed records through for
  the stream's width once. Unkeyed publishes through a plain
  `Client` move from a pooled stream to shard 0's own, which costs one stream
  open per stream on the first publish. `FELIX_PUB_SHARD_STREAMS` now applies
  to plain clients too; `0` restores the old routing.
- A follower stores the leader's append time with each record it replicates,
  instead of stamping it with its own clock, so after a failover the new
  leader reports the same record times, and `offset_for_time` gives the same
  answer, as before (#1045). Brokers offer the new `RECORD_TIMES` peer
  capability (`1 << 5`); a leader sends a follower that offered it
  `ReplicateTimedRecords` (internal kind 36), a labelled batch with one time
  per record, and a promoted leader taking a replica's tail asks with
  `ReplicateTimedFetch` (kind 37). An older follower is sent what it reads,
  and a newer follower receiving from an older leader uses its own clock, as
  before. Breaking for callers of felix-broker's
  `StreamLog::begin_append_marked_at` and `replication::apply`, which take the
  records' times (empty for this broker's clock), and of felix-wire's
  `ReplicateRecords` and `ReplicateFetch`, which gain `times` and `timed`.
- Breaking for Rust callers (#1017): `felix_wire::Message::Commit` has an
  `expected_offset` field, and `PublishRefusalReason` and
  `felix_broker::BrokerError` have new variants, so struct literals and
  exhaustive matches need updating.
- A durable stream no longer reserves a whole 256 MiB segment of disk per
  shard when it is created (#1016). The active segment reserves 1 MiB (or a
  sixteenth of the segment size, if smaller) and doubles the reservation each
  time its records pass half of it, up to the segment size. Each extension runs
  on a blocking thread after the append that earned it and is best effort: a
  failure is logged, counted in `felix_storage_segment_reserve_failed_total`,
  and never fails an append. Reserving still leaves the file size alone, so
  recovery is unchanged. `SegmentWriter::reopen` takes a reservation limit.
- Creating a stream or cache that already exists with the same configuration
  answers `200` with the existing one instead of `409` (#967). A different
  configuration under the same name is still `409`. A stream's `routing` only
  counts when the request names it. A caller that took `409` to mean "already
  there" should accept `200` as well.
- Breaking, Rust API: `Broker::claim_publish`, `publish_batch_with_outcome`,
  `claim_batch_idempotent` and `commit_to_handle` take the publisher;
  `ResumedSubscription::backlog` is a `Vec<RingRecord>`; `AppendRecord` and
  `LogRecord` have a `publisher` field; `StreamLog`'s append methods and
  `replication::apply` take per-record publishers; `ReplicateRecords` has
  `publishers` and `batch_checksum` covers them.
- A compacted cache log can no longer be read by an older broker. Compaction
  now writes each copied value as a version 2 cache record, which carries the
  value's original version; a broker from before this change refuses those
  records as corruption, so a node cannot be downgraded once it has compacted
  a cache. Records a client writes are unchanged. (#976)
- `felix_storage::StorageApi` has three new required methods (`put_if`,
  `delete_if`, `get_versioned`), and `CacheOp::Put` a `version` field. (#976)
- Breaking, Rust API: `IdempotentProducer` owns its client and has no
  lifetime parameter. `Client::idempotent_producer` and
  `ClusterClient::idempotent_producer` take `self: &Arc<Self>`, so wrap the
  client in an `Arc` first. The producer can now be stored or moved into a
  task. (#977)

### Fixed
- A request the broker refuses and then closes the stream for, such as a
  group describe without permission, reaches the client as the broker's coded
  error (#1078). The broker's response writer could see the stream's
  cancellation before the queued error and finish the stream without it, so the
  client reported "the broker closed the group stream" instead of `forbidden`.
- A broker notices its lease lapse within a sixteenth of the lease the control
  plane hands out, not of the 10s placeholder it starts on (#1071). The refresh
  that clears the cached admission flag, sets `felix_broker_lease_held` and
  ends a deposed leader's readers was paced once, at startup, so under a 1s
  lease it ran every 470ms instead of every 47ms. The commit-time lease check
  was always exact; this was admission and the metric running late. It also
  made the cluster harness's clock faults land late, since that refresh is
  what reads the clock on an idle broker, which failed
  `a_frozen_leader_is_refused_by_the_majority_its_successor_fenced`.
- A write that reaches a shard's new owner while it is still opening the
  shard, or just after its fence settles but before it publishes that it
  serves, is held until it serves instead of being refused with
  `shard_unavailable` / `not_ready` (#1085). Publishes, cache writes and
  counter adds were all exposed; a move's cut-over showed it as a refused
  counter add.
- The Rust client's cache worker keeps its stream after the broker refuses a
  cache or counter request (#1085). It used to stop on any error, so one
  refusal turned the requests that later landed on that worker into
  `cache worker closed`.
- A `Quorum` publish no longer waits out an unreachable follower when the
  other follower already holds the record but is still answering an earlier
  replication pass (#1080). The pass waiting for a majority had shipped only to
  the unreachable one, and the busy follower's answer reached the driver, not
  that pass, so the mark stayed put until the peer request timed out (5 s by
  default, past most publish timeouts). The answer now ends that wait and the
  next pass counts it.
- `felix_broker_shard_phase` reports `fencing`. The gauge left the phase out,
  so a promoted shard waiting for its fence was counted in no phase.
- A broker accepts a token carrying `node.view` or `node.manage`. Neither was
  an action it knew, so an operator token that also served the control plane
  failed to authenticate there.
- The docs no longer list `DropOld` as a working overflow policy (#1019). It is
  accepted at the broker, writer-lane and client stages but behaves as
  `DropNew` at each: the arriving batch is dropped, not the oldest. The status
  table, configuration reference and client docs now say so.
- JSON numbers survive a decode and re-encode exactly. serde_json's default
  float parser could land a long literal one ulp off, so an extension body the
  broker passed on carried a different number. Nightly fuzzing found it.
- Dropping an `IdempotentProducer` publish no longer ends the producer. The
  producer sends from a task of its own and a call waits on it, so a call
  dropped by a timeout, a `select!` or a hung-up handler still runs to its
  answer and the next batch goes out under the next sequence. A batch left in
  doubt with nobody waiting is re-sent by the producer, under its sequence,
  before the next batch on that shard. Dropping the producer lets what it was
  handed finish; `IdempotentProducer::close` waits for it. (#977)
- The history campaign could report a record delivered past the end of the
  final log (`lost-delivery`). Since #977 a dropped producer still sends what
  it was handed, so an append recorded as unknown could land after the final
  read. A stopping client now closes its producer and finishes its publishes
  before the final read is taken. `IdempotentProducer::close_within(timeout)`
  is new: `close`, but the producer's task is stopped at the timeout, so
  nothing it held is sent later. (#1075)
- `felixctl sub`, `cache get` and `cache watch` escape binary payloads on a
  terminal (`\x00`, `\u{85}`) instead of writing raw bytes that garble it;
  piped output is unchanged. `felixctl bench latency` payloads showed it.
- A log-backed cache's expiry could delete a value a put had just refreshed,
  when the put was waiting on its fsync as the expiry was written. The expiry
  now waits for a write to the key in flight before it checks. (#976)
- `felix-cluster up` held for more than an hour lost every control-plane call,
  teardown included, because its tokens and the brokers' node tokens were
  minted once with a one-hour life. The harness now mints tokens on use,
  rewrites each broker's node token file and the session file every half hour.
  `Cluster`'s `client_token`, `admin_token`, `operator_token`,
  `subscribe_only_token` and `group_operator_token` fields are now methods, and
  `ControlPlane`'s token methods moved to `felix_cluster::Credentials`.
- A cache follower that dropped a divergent suffix of its cache log, or of its
  counter log, kept the in-memory index or counter sums built from the dropped
  records, so after a promotion a key could read the value of whatever record
  replaced its offset. Both are now rebuilt from the log as it is. (#933)

### Documentation
- `Leader` mode's single writer is stated as resting on the lease: which
  faults let a deposed `Leader` leader acknowledge a write its successor never
  sees (a pause past the lease margins, a broker clock running slow against
  the control plane's), and that a clock step and `Quorum` with
  `majority_ack` are not exposed. A cluster test pins that a `Leader` stream
  refuses writes on a lapsed lease after `majority_ack` is finalized. (#1008)
- A publish acknowledged on enqueue (a `Leader` stream with `ack_on_commit`
  off, the default) is not readable until it is written, so a group poll,
  history read or replay sent right after the ack can miss it. Stated in the
  semantics and queues pages and on `Client::group_poll`. The end-to-end group
  tests in `cache_durability` now publish with commit acks; they assumed
  otherwise and failed intermittently. (#1025)
- Corrected four replication claims. Counter adds on a `Quorum` cache wait for
  a majority like puts and deletes; the log-backed cache stays Partial for its
  in-memory key index (#1073). A `Quorum` publish with no reachable majority
  is not refused up front: it waits, then fails with `quorum_timeout`. Under
  `majority_ack` a move's destination cut off from its followers at the
  cut-over waits for a majority instead of opening on the lease. A promoted
  leader's fence retries back off from 200 ms to 2 s. (#1074)

## [0.6.0-preview.2] - 2026-10-04

The second preview of 0.6.0, and the first release from the GetFelix
organization: images are under `ghcr.io/getfelix`, and the crates, npm and
Python packages point at `GetFelix/felix`. Subscribers learn when they fall
behind and where to resume, consumer groups report skipped offsets, a slow
disk or a stalled shard no longer holds up the rest of a broker, and several
failover and many-subscription delivery bugs are fixed. `pip` will not install
it without `--pre`.

### Added
- A durable-stream subscription that falls behind is told so, even when
  nothing is published after the drop. A broker ends it with
  `subscription_lagged` (`FEATURE_SUBSCRIPTION_LAGGED`, `0x20_0000`) naming the
  first offset its queue for that subscriber dropped, after delivering what was
  queued before it. felix-client does the same for drops in its own queue, and
  `Subscription::next_event` returns a `SubscriptionLagged { resume_from }`
  error. `ClusterSubscription` resubscribes after its last event, which replays
  the dropped records from the log, and `ShardedSubscription` reports the shard
  lost and recovers it the same way, also after its last event. Neither resumes
  at `resume_from`: the broker's connection writer can drop a frame for a slow
  subscription without reporting it, below that offset. Drops a resume already
  filled from disk do not count. (#965)

- A client can ask for commit acks, and the offsets they carry, on its own
  connections: `ClientConfig::ack_on_commit` offers `FEATURE_ACK_ON_COMMIT`
  (`0x8_0000`), and a broker that honours it answers that connection's
  acknowledged publishes after the write, as `FELIX_ACK_ON_COMMIT=true` does
  for every client. `Client::supports_ack_on_commit` says whether a broker
  does. Other clients on the broker are unchanged. (#956)
- A consumer-group record says how many offsets directly below it were
  settled without delivery (generation-start records, records retention
  removed first): `skipped_before` on `GroupRecord`, in the wire's
  `group_records`, and in the Python and Node clients (`skippedBefore`).
  Negotiated as `FEATURE_GROUP_SKIPPED` (`0x40_0000`), which the Felix
  clients offer: a client that did not offer it, or a record with nothing
  skipped, gets the frame without the field. (#963)
  Left out when zero, so older clients get the same frames. (#963)
- A consumer-group member can name itself and take back what a previous
  process under its name held: `group_poll` accepts `consumer` and `reclaim`
  (`FEATURE_GROUP_CONSUMER`, `0x10_0000`), `Client::group_poll_as` and
  `ClusterClient::group_poll_as` take a `GroupMember`, and the Python and Node
  `group_poll` take `consumer` and `reclaim`. A restarted member no longer
  waits out the visibility timeout for its records. A member is the name and
  the connection's principal, and a name is 1 to 128 bytes. A connection's
  first poll with `reclaim` reserves the claims the member holds from older
  connections; they go back to it before anything else, over as many polls as
  it takes, until taken back or lapsed. Later reclaims on that connection, and
  reclaims from older connections, do nothing. (#962)
- Development tokens without an identity provider. With
  `FELIX_BOOTSTRAP_DEV_TOKENS=true` the bootstrap listener serves
  `POST /internal/bootstrap/tenants/{tenant}/dev-token`, which mints a Felix
  token (and refresh token) for any principal of an initialized tenant with
  what RBAC grants it. Startup refuses it unless bootstrap is on a loopback
  bind. (#954)
- `felix-client` re-exports `AckMode`, `BrokerEndpoint` and `ShardRouting`,
  so an application no longer needs `felix-wire` as a direct dependency to
  call it. (#937)
- `quic_client_config_with_identity` presents a client certificate, and
  `ClientIdentity::from_pem_files` and `root_store_from_pem_file` read one and
  a CA from PEM files, so mutual TLS no longer means building the rustls
  config by hand. felixctl uses them and drops its `rustls` and `felix-wire`
  dependencies. (#937)
- `ClusterClient::subscribe_shard` subscribes to one chosen shard and follows
  it to its owner and through moves, as `subscribe_from` does for shard 0.
  `felixctl sub --shard` uses it, so it now follows a moved shard too. (#937)
- `ClusterClient::finish` flushes unacknowledged publishes on every broker the
  client holds before the process exits. `felixctl pub --ack none` now
  publishes through the cluster client and calls it. (#937)
- `IdempotentProducer::publish_keyed` and `publish_batch_keyed` publish
  idempotently with a routing key. The producer keeps a sequence per shard,
  which is what the leader checks, rather than one per stream. `felixctl pub`
  accepts `--idempotent` with `--key`. (#937)
- Brokers answer `shard_owners` (`FEATURE_SHARD_OWNERS`, `0x4_0000`): which
  broker owns each shard of a stream or cache, with its client address and
  generation.
  `Client::shard_owners` asks it. `felixctl topology` takes owners from the
  broker and needs a control-plane URL only for replicas and state. (#937)
- `ClusterClient` has `cache_put`, `cache_get`, `cache_delete`, `counter_add`
  and `counter_get`. Each goes to the key's shard owner when the client knows
  it (asked once per cache with `shard_owners`), else through the broker in
  use, which forwards; a failed read is asked again once, a write is not sent
  twice. `felixctl cache` uses them. (#937)
- The storage fault file takes `write_delay_ms=<n>`, which delays every
  segment write the way a throttled `write()` does. (#909)

### Changed
- **Breaking:** a felix-client subscription to a durable stream no longer
  carries on past a dropped record. Under `DropNew` or `DropOld` it ends with
  `SubscriptionLagged` at the first drop instead, in this client's queue or
  the broker's. In-memory streams, which have no offset to resume from, keep
  dropping as before. (#965)

- Connection ids (`felix_transport::ConnectionId`) count up from 1 per process
  instead of reusing quinn's `stable_id`, which is an address and can repeat
  once a connection is freed.
- The control plane accepts RS256 ID tokens from an upstream identity
  provider by default, next to ES256. Most providers sign with RS256, so a
  first setup against Dex, Keycloak, Auth0, Entra ID, Google or Okta no longer
  fails with an unsupported algorithm. `FELIX_CONTROLPLANE_OIDC_ALLOWED_ALGORITHMS`
  still narrows it. (#984)
- A subscribe with no start position, from a client that negotiated event
  offsets, is now `latest`: on a durable stream its `subscribed` carries
  `start_offset` and `live_offset`, so the client knows where live delivery
  began. Before, only an explicit `latest` reported them. Clients without
  offsets get the frame they always did. Like an explicit `latest`, such a
  subscribe can now be refused with a retryable `not_ready` or `fenced` on a
  `Quorum` shard that is settling or refusing reads. And a
  `ClusterSubscription` that loses its connection before delivering anything
  now resumes from that exact offset rather than the new tail: no gap, but it
  can fail with "cursor too old" if retention passed it meanwhile. (#961)
- A cache entry whose TTL passes is now a change a watch receives. The
  shard's leader writes a delete for it within about a second, through the
  write fence and replicated like any write, so a watcher no longer has to
  run its own timers. Reads still treat an entry as absent the moment it
  lapses. `StorageApi` gains `open_shards` and `expire_due`. (#960)
- `felixctl pub` says how many acknowledgements came back without an offset
  and why, instead of leaving it to a `null` in `--json`. An owner that acks
  on enqueue (`ack_on_commit` off) answers before the record has an offset,
  while a publish forwarded through another broker is answered after the
  write and carries one. The protocol and client docs now state that rule
  (#941).

- The broker's client listeners take their QUIC receive windows from new
  settings, `pub_conn_recv_window` and `pub_stream_recv_window`
  (`FELIX_BROKER_PUB_CONN_RECV_WINDOW`, `FELIX_BROKER_PUB_STREAM_RECV_WINDOW`).
  Both default to `pub_conn_inflight_bytes` (16 MiB), raised to
  `max_frame_bytes` if that is larger. They used the cache windows, 256 MiB per
  connection and 64 MiB per stream, so a client whose publishes waited on
  ingress could leave far more unread data in the broker than the ingress
  budget allows, and learned about a slow disk minutes late (#923). Startup
  refuses a window below `max_frame_bytes` or a stream window above the
  connection window. Larger windows can still help on a path with a large
  bandwidth-delay product; set both settings to the old values to get them
  back.
- **Breaking:** the broker no longer reads `cache_conn_recv_window` and
  `cache_stream_recv_window` from its config file, which now refuses them as
  unknown keys, and ignores `FELIX_CACHE_CONN_RECV_WINDOW` and
  `FELIX_CACHE_STREAM_RECV_WINDOW`. Those remain client settings.

### Fixed

- **A stream's retention from the control plane now bounds its logs.** It
  was stored and never read: every durable stream got the broker-wide
  `FELIX_DURABLE_RETENTION_BYTES` / `FELIX_DURABLE_RETENTION_SECONDS`. A
  stream's `max_size_bytes` and `max_age_seconds` now bound its shard logs,
  each falling back to the broker's setting when unset, and a patch reaches
  open logs without a restart. The control plane refuses a zero bound.
  `StreamMetadata` gains `retention`, and `DiskLog::set_retention` and
  `DiskLogProvider::set_stream_retention` set bounds after a log opens. (#964)
- The Docker Compose, installation and Kubernetes pages pull the
  `0.6.0-preview` images instead of `0.5.0`, and a release tag now fails
  `check_release_version.py` while any doc pins a `ghcr.io/getfelix/felix*`
  image at another version. (#957)
- `felixctl` saves its config through a temporary file that is synced and
  renamed into place, and makes it owner-only even when it already existed
  with wider permissions. A crash mid-save no longer leaves an empty config.
- **The npm client's Linux addons load on glibc 2.28.** They were built
  against the release runners' glibc 2.38 and failed to load on Debian
  bookworm, RHEL 8 and `node:*-bookworm` images. The release now links them
  against glibc 2.28 with cargo-zigbuild and fails if an addon needs a newer
  glibc symbol. (#981)
- **A broker promoted after it moved a shard away is fenced again.** A
  broker that had drained a shard into a move kept that fact after the move
  finished, and when a later failover gave it the shard back it took that
  for a cancelled move and opened without fencing. The previous leader, cut
  off rather than gone, could then still commit a write with a follower that
  had not heard of the promotion, at the offset the new leader started its
  generation at. The history campaign saw one value at two offsets and a
  subscriber told the first held no event. Only the generation right after
  the draining one now counts as a hand-back. (#971)
- **Cluster discovery reaches brokers that advertise a DNS name.**
  `ClusterClient` kept only advertised client addresses that parsed as IP
  addresses, silently, so a cluster advertising names looked like its seeds
  alone, and shard owners, cache owners, redirects and moved-shard hints given
  by name fell back to the entry broker. It now resolves a name each time it
  is handed one, logs one that does not resolve, and checks that broker's
  certificate against the name. The broker refuses a `FELIX_CLIENT_ADVERTISE_ADDR`
  that is not `host:port` at startup. (#982)
- **The npm and Python clients' cache, counter and stream-shard calls fail
  over.** They called the broker the client entered by directly, so once it
  died they kept going to it while other seeds were up. They now go through
  `ClusterClient` like publishes do, which routes cache calls to the key's
  owner and moves to another broker when the one in use is gone.
  `ClusterClient::stream_shards` is new. The conformance catalogue gains
  `fault.cache_through_a_reset_link`. (#979)
- **A full disk is reported as a full disk.** When the disk filled while a
  log was being created, its first segment was left with no header, and every
  later open reported corruption, even once space was freed. Group polls on a
  new shard hit it first, since a shard's cursor and dead-letter logs are made
  on demand. A segment whose creation fails is now removed, and recovery
  starts a log whose only segment never got a header afresh. `ENOSPC` and
  quota errors are `StorageError::Full` and `BrokerError::StorageFull`,
  counted by `felix_storage_full_total`, and clients see `overloaded` (retry
  after) with nothing written. Breaking for code that matches either enum
  exhaustively. (#983)
- **A cache watch that reaches a broker just after it stopped serving the
  shard is refused instead of left waiting**, as subscribes already were. One
  registered in that moment was never ended and looked like a quiet key. It
  is now answered `shard_unavailable` (`moving`), and the client retries
  where the shard is served. (#986)
- **Many subscriptions on one connection no longer lose deliveries at the
  default queue bound.** A publish fanned out to every subscription on a
  connection put one entry per subscription on the connection's writer lane
  and on its connection writer queue, both 64 deep by default, and under
  `drop_new` the overflow was dropped, the connection queue's without a
  count. Those two hand-offs now wait when full. Drops happen only in each
  subscription's own queues and are all counted in
  `felix_sub_queue_dropped_total`. `felix_subscriber_lane_dropped_total` is
  gone, since nothing is dropped where it counted. (#978)
- **A standalone broker keeps its control-plane credential current.** A
  broker without `FELIX_NODE_ID` read its node token once at startup and
  never refreshed it, so its catalog sync was refused once an exchanged token
  expired, fifteen minutes in. It now re-reads `FELIX_NODE_TOKEN_FILE` and
  honours `FELIX_NODE_REFRESH_TOKEN_FILE` the way cluster members do. The two
  settings moved from `MembershipConfig` to `BrokerConfig`. (#955)
- **A subscribe that reaches a broker just after it stopped serving the shard
  is refused instead of left waiting.** A broker ends a shard's readers before
  its routes catch up with the move or failover, so for that moment it still
  accepted subscribes, and one registered then was never ended: it delivered
  nothing more, for good. It is now answered `shard_unavailable` (`moving`),
  and the client retries where the shard is served.

- **A `Quorum` stream's held batch is no longer stranded when the last mark
  that covers it arrives while the shard's bound is refused or settling.** The
  release now rechecks the bound while anything is held, so a route or lease
  change that makes the bound cover it delivers it to live subscribers. Before,
  a subscriber could stop short of records every read of the log returned.

- **A slow or throttled disk no longer stalls the broker's runtime.** A
  durable append's `write()` ran on the Tokio worker that called it, under a
  synchronous lock every reader of that log also took, and once Linux
  throttles a process that dirties pages faster than the device takes them,
  `write()` blocks for up to hundreds of milliseconds. Each log now appends on
  a thread of its own, started on demand and stopped after 10 s idle like its
  flush thread, and the write runs with the lock released. A lone unbatched
  publisher loses 4 to 6% of its throughput to the hand-off, one sending
  batches of 16 gains about a tenth, and several publishers on one log get
  about twice the throughput with p99 in tens of microseconds. Sparse index
  entries are written 256 at a time instead of with each append that crosses
  an interval. `felix_storage_sync_batch_appends` now counts the records each
  flush covered rather than the callers waiting when it started, so publishes
  the broker merges into one append count once each, and a client batch of N
  records counts N. See
  `docs/storage-performance.md`. (#909)
- **Breaking:** `StreamLog::begin_append`, `begin_append_marked` and
  `continue_batch` take the stream's `CommitSequencer` and return the claimed
  `CommitTurn` with the `PendingAppend`. `DiskLog::append_claimed` and
  `continue_claimed` (which replaces `continue_pending`) make that claim on the
  append thread, so a caller cancelled before it hears its offsets still
  releases its range. (#909)
- **A stalled shard no longer stalls publishes to healthy shards on the same
  connection.** The pipelined publish window was counted per connection, so a
  stream whose publishes waited on one stuck shard (a quorum wait, say) could
  take every slot and stop the connection's other streams. The broker now
  grants `publish_window` per stream and says so with a new feature bit,
  `FEATURE_STREAM_PUBLISH_WINDOW` (`0x2_0000`). The Rust client gives each
  stream its own window against such a broker and keeps sharing one per
  connection against an older broker. Older clients keep working: they share
  one window across their streams, which stays inside every stream's. (#843)
- **Through a `ClusterClient`, a stalled shard no longer holds up other
  shards of the same stream, or streams that share its QUIC stream.** A
  pipelining stream is answered in request order, and the Rust client hashed
  every shard of a stream onto one of its pooled QUIC streams, so a stuck
  shard held back answers the other shards had already committed.
  `ClusterClient` knows the shard of every publish it makes, so it now gives
  each shard a QUIC stream of its own: plain, keyed and idempotent publishes
  alike. Up to `publish_shard_streams` of them per broker it talks to
  (`FELIX_PUB_SHARD_STREAMS`, default 16), opened on a shard's first publish
  and kept; shards past that share the pool as before, and `0` turns them
  off. A plain `Client` does not know a stream's width and routes exactly as
  before, one writer per stream. No wire change. (#843)

- The control plane's Raft leader no longer retries a down or misconfigured
  member in a tight loop. Refused connections, timeouts and non-2xx replies
  now back off (one heartbeat interval, doubling to one second), and the
  error names the HTTP status instead of a JSON parse failure. Unit tests in
  the control-plane crate no longer print their logs to stdout.

## [0.6.0-preview] - 2026-10-02

A preview of 0.6.0. Shards move between live brokers without refusing
writes, `Quorum` streams can acknowledge by their followers and serve reads
without the lease once an operator finalizes the matching fleet features,
storage recovers from power loss and failed fsyncs without losing
acknowledged records, and Kafka clients can produce and consume. `pip` will not install it without `--pre`.

**A note on the version string.** Cargo and npm carry `0.6.0-preview`
verbatim. PEP 440 normalises it to `0.6.0rc0` (`preview` is one of its
spellings of `rc`), so the wheel's version differs from the crate's and the
npm package's on purpose. It sorts before `0.6.0` on all three.

**Upgrade notes.** These need action, and each is marked **Breaking** below:

- Raft control planes need `FELIX_RAFT_CLUSTER_ID`, `FELIX_RAFT_BIND_ADDR`
  and `FELIX_RAFT_PEER_TOKEN` (or `FELIX_RAFT_INSECURE_PEERS=true`);
  `FELIX_RAFT_PEERS` now lists peer-listener addresses, and a new group needs
  `FELIX_RAFT_INITIAL_CLUSTER_STATE=new`. The Helm chart needs a peer-token
  Secret.
- Clustered brokers need peer mTLS (`FELIX_INTERNAL_TLS_*`) or
  `FELIX_INTERNAL_ALLOW_UNAUTHENTICATED=true`; the chart needs
  `broker.peerTls.enabled` or `broker.peerTls.allowUnauthenticated`.
- A broker outside Helm with `FELIX_QUIC_LISTENERS` unset binds up to four
  client listeners on consecutive ports. A container that publishes only
  port 5000 needs `FELIX_QUIC_LISTENERS=1`.
- A replication-factor-1 durable shard now waits for its owner instead of
  failing over empty.
- Publish scheduling settings (`FELIX_BROKER_PUB_*`) keep their names but
  change meaning.
- Control-plane listings return at most 1000 entries per page.
- `stream.subscribe` alone no longer allows redriving or discarding dead
  letters.
- New segments are written in storage format v3 and later, which 0.5.0
  cannot read.
- Prefix cache watches on multi-shard caches must name a shard.
- Several metrics, Rust APIs and crate paths changed; see Changed.


### Security

- **A refresh cannot widen its exchange.** The exchange's `requested`,
  `resources` and `audience` are stored with the refresh chain and re-applied
  on every refresh; a refresh naming another audience is a `400`. Postgres
  gains a nullable `refresh_tokens.narrowing` column; older tokens refresh as
  before. On Raft, roll every member before relying on it.
- **Changing an IdP issuer's trust takes cluster rights.** Changing an
  existing issuer's `jwks_url`/`discovery_url`, audiences or claim mapping,
  registering an issuer another tenant already uses, or deleting an issuer
  needs `tenant.manage:cluster:*`. A tenant admin can still add an issuer no
  other tenant uses. (#755, #852) IdP
  fetches no longer follow redirects and refuse private, link-local and
  unique-local addresses unless `FELIX_CONTROLPLANE_OIDC_ALLOW_PRIVATE_IDP`
  is set.
- **Control-plane authorization can shrink.** `DELETE .../rbac/policies` and
  `.../rbac/groupings` remove rules (same scope as adding them);
  `POST /v1/tenants/{t}/refresh-tokens/revoke` ends a principal's refresh
  chains; `/v1/tenants/{t}/signing-keys` stages, activates and retires tenant
  signing keys. On Raft they are refused (409) until every member runs this
  release.
- **IdP groups are scoped by issuer** (`group:{issuer}#{name}`), so an IdP a
  tenant admin registers cannot claim another IdP's groups. Bare
  `group:{name}` groupings need migrating; see `docs/auth.md`
  (`FELIX_CONTROLPLANE_LEGACY_UNSCOPED_GROUPS` bridges the migration).
- **The control-plane API refuses broker-audience tokens.** Exchange and
  refresh take `"audience": "felix-controlplane"` for API callers, including
  broker node credentials; `FELIX_CONTROLPLANE_ACCEPT_BROKER_AUDIENCE` bridges
  the migration.
- **IdP discovery and JWKS URLs must be HTTPS** (plain HTTP on loopback, or
  with `FELIX_CONTROLPLANE_OIDC_ALLOW_INSECURE_HTTP`), and a discovery
  document must name the configured issuer.
- Token exchange `resources` now narrow grants instead of passing a broader
  grant through unchanged.
- Tenant, namespace, stream and cache names are validated at creation; `*`,
  `/`, `:` and similar are refused.
- Postgres `delete_node` and assignment writes lock the node row, so a racing
  delete can no longer leave an assignment to a deleted node; a node that is
  still a replica can no longer be deleted.
- Live tokens no longer appear in `Debug` output, and migration exports are
  written mode `0600`.
- **Breaking: Raft peers are served on their own authenticated listener.**
  Raft RPCs used to sit on the public API port with no authentication, where
  one `propose` could replace the metadata store. They are now served only on
  `FELIX_RAFT_BIND_ADDR`, and every request carries the cluster id and
  `FELIX_RAFT_PEER_TOKEN` (at least 32 characters; `FELIX_RAFT_INSECURE_PEERS=true`
  skips it). `FELIX_RAFT_PEERS` now lists peer-listener addresses. Optional peer
  mTLS: `FELIX_RAFT_TLS_CERT`, `FELIX_RAFT_TLS_KEY`, `FELIX_RAFT_TLS_CA`, all
  three or none. `felix-controlplane migrate import` authenticates as a peer
  and must target a peer address. Helm gains
  `controlplane.storage.raft.peerPort` (8444), `clusterId`,
  `peerToken.existingSecret`/`tokenKey` and `insecurePeers`, and refuses to
  render without a token Secret. (#727)
- **Breaking: clustered brokers require peer mTLS.** A broker with
  `FELIX_NODE_ID` set refuses to start without `FELIX_INTERNAL_TLS_CERT`,
  `FELIX_INTERNAL_TLS_KEY` and `FELIX_INTERNAL_TLS_CA`, unless
  `FELIX_INTERNAL_ALLOW_UNAUTHENTICATED=true`. This holds at replication
  factor 1 too, since writes are forwarded over that port. The Helm chart
  refuses to render unless `broker.peerTls.enabled` or
  `broker.peerTls.allowUnauthenticated` is set. (#739)
- **Unauthenticated QUIC connections are bounded.** A peer could make the
  broker reserve 16 MiB per stream from a 12-byte header, on up to 2,048
  streams, with no deadline. Before a connection authenticates, frames are
  capped at `FELIX_PREAUTH_MAX_FRAME_BYTES` (default 64 KiB) and at most
  `FELIX_PREAUTH_MAX_STREAMS_PER_CONN` (default 16) streams are read. A
  connection with no authenticated stream after `FELIX_AUTH_TIMEOUT_MS`
  (default 10 s, `0` off) is closed. `FELIX_MAX_CLIENT_CONNECTIONS` (default
  8192) caps connections per broker, and a stalled handshake no longer blocks
  the accept loop. New metrics `felix_quic_connections_refused_total`,
  `felix_quic_handshake_failures_total` and `felix_quic_auth_timeout_total`.
  A client older than this release that leaves an event connection idle for
  over 10 s before subscribing loses it; raise or disable
  `FELIX_AUTH_TIMEOUT_MS` for those. (#736)
- **The broker's pre-auth JWKS fetch cannot be used to flood the control
  plane.** Implausible tenant ids are refused without a request, unknown
  tenants are refused locally once the first catalog sync lands, concurrent
  misses share one fetch, failures are cached for 5 s, and at most 8 fetches
  run at once with a 5 s timeout. (#736)
- **Tokens can be bound to the client certificate.** With
  `FELIX_TLS_CLIENT_CERT_BIND_SUBJECT=true` (which needs
  `FELIX_TLS_CLIENT_CA`), a client that presents a certificate must use a
  token whose `sub` the certificate names: a URI SAN `felix:principal:<sub>`,
  or a DNS or IP SAN equal to `sub`. Control-plane principal ids match only
  through the URI SAN. The check covers QUIC `auth` and Kafka SASL/PLAIN over
  TLS. (#751, #758, #771)
- **The vendored Kafka decoder no longer trusts counts from the wire.** A
  66-byte produce batch could make it reserve over 3 GB, and a 1 MiB Metadata
  frame about 72 MiB, before decoding anything. Reservations are now capped by
  the bytes left in the frame. A record whose offset or timestamp delta
  overflows the batch base is refused instead of panicking or wrapping.
  (#762, #768, #821)
- **Breaking: consumer groups have their own authorization actions.**
  `group.consume` covers poll, ack, nack and listing dead letters;
  `group.manage` covers redrive and discard. `stream.subscribe` still grants
  `group.consume` and `stream.manage` still grants `group.manage`, but a
  principal with only `stream.subscribe` can no longer redrive or discard.
  Both can be granted on one group, `group:{tenant}/{namespace}/{stream}/{group}`;
  where a principal holds a group grant for an action on a stream, only its
  group grants count there. Upgrade brokers before writing policies that use
  the new actions, since an older broker refuses tokens that carry them.
  (#731, #744)

### Added

- **`felixctl`, a command-line tool (#872).** `pub` (from an argument, a file
  or stdin; keyed, unacknowledged or idempotent), `sub` (from `latest`,
  `earliest` or an offset, one shard or all), `cache get|put|del|watch`,
  `topology` (shard count, owners and brokers), read-only `tenant`,
  `namespace`, `stream`, `cache ls|info`, `node` and `shard` listings that
  follow `next_cursor`, and `bench ingest|latency|fanout|cache`. Named contexts
  in `felixctl/config.toml`, overridden by new `FELIX_*` variables
  (`FELIX_CLI_CONFIG`, `FELIX_CONTEXT`, `FELIX_BROKERS`, `FELIX_NAMESPACE`,
  `FELIX_AUTH_TOKEN_FILE`, `FELIX_CONTROLPLANE_TOKEN`,
  `FELIX_CONTROLPLANE_TOKEN_FILE`, `FELIX_CA_FILE`, `FELIX_CLIENT_CERT_FILE`,
  `FELIX_CLIENT_KEY_FILE`, `FELIX_SERVER_NAME`), overridden by flags. `--json`
  everywhere, distinct exit statuses, shell completions and man pages.
- **Releases ship felixctl.** A tag attaches `felixctl-<tag>-<target>`
  archives for Linux x86_64 and aarch64, macOS aarch64 and x86_64, and Windows
  x86_64, each with a `.sha256`, completions and man pages; pushes
  `ghcr.io/<owner>/felixctl` for amd64 and arm64; and publishes `felix-loadgen`
  and `felixctl` to crates.io after the client. The crates.io job packages
  every crate before uploading any, and uses trusted publishing when no
  `CARGO_REGISTRY_TOKEN` is set. `release.yml` takes `dry_run` (build
  everything, publish nothing) and `ref` (build a branch as if it were `tag`,
  dry runs only), so a release can be rehearsed before its tag exists.
- **`felix-loadgen` is also a library.** `felix_loadgen::run` runs a scenario
  and returns its `LOADGEN_JSON` object; `felixctl bench` uses it. The binary's
  flags and output are unchanged. The crate is now publishable.
- **`felix-cluster up` creates a cache named `users`, and its session file
  names each broker's certificate (`cert_file`),** so a client can verify the
  brokers it connects to.
- **`felix-loadgen` ingest: `--in-flight <n>`, `--duration-secs`, `--start-at`.** `--in-flight`
  sends acked batches with `n` outstanding per publisher and reports their ack latency, so a
  run measures what a client that waits for durability gets and uses the publish window.
  The other two size a run by time and start every generator at the same instant. The Azure
  drivers use all three, and gained a `shapes` step (payload x batch x acked) and, in
  session C, lease and lease-free passes.
- **`felix-loadgen pubsub` publishes to the shard's owner.** Single publishes went through
  the first broker, so latency depended on which broker led the shard and a relayed publish
  paid an extra round trip to the owner. `--via-entry` keeps the old path.

- **Publish acknowledgements say where the batch landed.** A client that
  offers the new frame flag `FLAG_BINARY_PUBLISH_ACK_OFFSET` (`0x1000`) gets
  the offset of the batch's first record on a successful binary ack, and as
  `offset` on a JSON `publish_ok`. The broker sends it only when it answers
  after the write; a client that did not offer the bit gets byte-identical
  frames. A duplicate idempotent batch reports the original's offset, and a
  forwarded batch reports the owner's, through a new peer capability
  `FORWARD_OFFSETS`. `Publisher::publish`, `publish_batch` and friends,
  `ClusterClient::publish` and `IdempotentProducer::publish` now return
  `Result<Option<u64>>` instead of `Result<()>`; the Python and Node clients
  return the offset too. The history checker now checks every acknowledged
  append against the offset it was acknowledged at (#876).

- **Placement sees halted replicas (#874).** A leader's replica report names
  the followers it has stopped shipping to, with the reason (`diverged` or
  `needs_bootstrap`), as an optional `halted` field that is omitted when empty.
  The control plane stores them with the report, keeping when each halt began:
  Postgres gains `replica_reports.halted` (migration 0023), and on Raft the
  field is metadata level 4, dropped until every member is upgraded. Placement
  never picks a halted copy as a move, replacement or restore destination,
  gives up a move whose destination halts (step `halted`) and places it
  elsewhere, counts a halted copy as missing, and replaces one halted for
  `FELIX_SHARD_RESTORE_AFTER_MS`. An operator's move to one is refused with
  `destination_halted`, and a drain with nowhere else to go says which copy is
  halted. `GET /v1/placement/replication` and `felix-controlplane admin
  replication` list halted copies, and `felix_shard_replicas_halted` counts
  them.

- **Placement restores a shard's replication factor.** A follower whose broker
  has been down or gone for `FELIX_SHARD_RESTORE_AFTER_MS` (`shard_restore_after_ms`,
  five minutes by default, `0` to turn it off) is replaced by a copy on a live
  broker. A replica set a failover left short of its factor is topped up once a
  broker is free, which covers a cache or `Leader` stream whose failover dropped
  the dead leader. The copy joins and is seated the way a drain's replacement
  is, so a `Quorum` stream keeps the old set's majority rule. The restore is
  stored in the assignment (move reason `restore`) and resumes across
  control-plane restarts, and a destination that dies mid-copy is replaced.
  A short set grows before a lost follower in it is replaced, nothing starts
  until the leader has reported at its generation, and a failover keeps a copy
  that was joining a set of two, since the leader counted it.
  New: `felix_shards_under_replicated`, `felix_shard_replicas_missing`,
  `GET /v1/placement/replication` and `felix-controlplane admin replication`.
  The move step `Seat` now names the follower it replaces as optional, and
  `MoveStep::Restore` and `MoveReason::Restore` are new. A control plane that
  predates `restore` cannot read an assignment with that move reason, so
  upgrade every control-plane instance before relying on it.

- **Adversarial history campaign and liveness checks.** The history
  checker's nemesis gains compound faults on four brokers: two brokers killed
  at once, a leader isolated from its peers and the control plane until it
  fails over, a partition beside a delayed link, two random faults together,
  a move whose source or destination is killed, restart loops, torn segment
  writes, and drains that replace follower copies. After every heal the
  campaign now waits for each shard to serve again and fails naming any shard
  that is stuck and why. `FELIX_HISTORY_NEMESIS` picks the nemesis, and the
  nightly workflow runs both.
- **Power loss, control-plane crashes and delivery checks in the history
  campaign.** The adversarial nemesis can cut power to every broker at once,
  keeping only what each one flushed, and crash the control plane while a
  move, drain or failover is in flight. Live subscribers now follow each list
  for the whole run, and three new rules check that delivery follows offset
  order, that nothing delivered is later lost, and that every record is
  either delivered or skipped visibly. Debug and `fault-injection` brokers
  take the power loss from `FELIX_STORAGE_POWER_LOSS_ROOT` and the storage
  fault file, on Linux. The harness keeps broker storage in `storage/` under
  each node's data directory.
- **Atomic commits on one shard.** `Client::commit(tenant, namespace,
  entity_key, [publish | enqueue, put, delete])` writes an event and state
  updates as one record on the stream shard `entity_key` routes to, and
  `state_get` reads that state with the commit's offset as its version. No
  reader sees part of a commit, across failover and promotion. Operations on
  another stream are refused with `CommitError::NotOnOwningShard`, never
  split. New wire requests `commit`/`state_get` behind
  `FEATURE_ATOMIC_COMMIT`; storage format v5 (a segment is written at v5
  only to hold a commit record); replication mark byte `4`; fleet feature
  `atomic_commit`, which a cluster must finalize before commits are accepted.
  See `docs/atomic-commit.md`.
- **Jump-hash stream routing once the `jump_hash_routing` fleet feature is
  finalized.** A stream's key-to-shard mapping (`routing`: `modulo` or
  `jump_hash`) is fixed at creation; streams created after the finalize get
  jump consistent hashing, and existing streams keep modulo, so no key moves.
  Postgres gains a nullable `streams.routing` column (migration 0022). Shard
  assignments and `stream_shards_view` carry `routing` only for jump-hash
  streams, the broker resolves keyed publishes by it, and `ClusterClient`
  routes by it. `Client::stream_routing` is new; `felix_router::Placed` gains
  a `routing` field.
- **Readers and consumer groups on `Quorum` shards without the lease** once
  `lease_free_reads` is finalized (#885). Subscriptions, replay, Kafka fetches
  and cache watches on a replicated `Quorum` shard keep going when the lease
  lapses, since they see only the committed mark. They end when a follower
  refuses the leader for a newer one, or when no majority has confirmed it for
  a lease duration (a round runs every quarter lease while the lease is
  lapsed). Group polls, acks, nacks and dead-letter changes skip the lease and
  are confirmed by a read-index round after they are durable and before they
  are acknowledged; a refused round answers `leadership_lost`. Kafka produce
  now takes its lease check from the shard fence, like a native publish, so a
  `majority_ack` shard takes Kafka writes without the lease too.
  `BrokerCluster::with_writes` loses its lease argument. TLA+:
  `FelixShardSessions.tla`, with `Subscriber` and `GroupRound` passing
  `NoLostDelivery` and `NoStaleGroupCommit`, and `PastMark`, `GroupNoRound`
  and `GroupLease` violating them. See `docs/replication-design.md`, "Readers
  and group sessions without the lease".
- **`Quorum` cache reads without the lease once the `lease_free_reads` fleet
  feature is finalized** (with `majority_ack` and `generation_start`). A get
  or counter get on a replicated `Quorum` cache, local or forwarded, takes its
  value and then confirms leadership read-index style: the promotion fence at
  the broker's own generation goes to every replica, and the read is answered
  once a majority, the broker included, has taken it. Concurrent reads share
  rounds, only ever one that started after them. A cache replica also refuses
  the round when its counter log accepted a newer leader. A same-generation
  fence is now counted as `fence_confirmed` and not logged. New
  `FELIX_QUORUM_READS` (`majority` or `lease`) keeps a broker on the lease. No
  wire change. TLA+:
  `FelixShardReads.tla`, with `FelixShardReadsRound` passing `NoStaleRead`
  under drift and no margin and `FelixShardReadsNoRound` /
  `FelixShardReadsLease` violating it; `check_tla.sh` takes `TLC_WORKERS`.
  See `docs/replication-design.md`, "Reads without the lease".
- **`Quorum` streams acknowledge by their followers once the `majority_ack`
  fleet feature is finalized.** A write is acknowledged when a majority of the
  replica set, the leader included, has answered `ReplicateOk` for it at the
  leader's generation; the control-plane report goes out behind the mark for
  placement only, and the lease is off the write's path (admission, commit and
  acknowledgement). A leader counts itself only while it has accepted no newer
  generation, and a promoted leader never opens a stream shard on the lease.
  Needs `generation_start` finalized too. A broker running with
  `FELIX_INTERNAL_FENCE=false` does not report the feature. `Leader` streams
  and cache writes keep the lease; `lease_free_reads` takes it off reads and
  group operations. TLA+: `HeldAtGen` counts
  follower answers (`confirmed`), and `FelixShardFigure8FollowerAcks` /
  `FelixShardFigure8FollowerAcksNoStartRecord` join `check_tla.sh`;
  `FelixShardFencedAck` now includes the start record. See
  `docs/replication-design.md`, "Acknowledging by the followers".
- `scripts/check_tla.sh` takes configuration names to check only those.
- **Fleet features: cross-broker behaviour turns on only when an operator
  finalizes it.** A broker reports the features it implements at
  registration (`features`, optional), and the control plane tracks the set
  every live or draining broker supports. Support enables nothing:
  `POST /v1/fleet/features/{feature}/finalize` (or `felix-controlplane admin
  features finalize <feature> [--dry-run]`) enables one, refused until every
  serving broker supports it. Registration and every heartbeat answer with
  the enabled set as `fleet_features`; `GET /v1/fleet/features` and `admin
  features` show supported and enabled. Brokers check it through
  `felix_common::fleet::FleetGate` and export
  `felix_broker_fleet_feature_enabled`. Before a finalize any broker can be
  rolled back; after it, finalizing is one-way and a broker without the
  feature is refused at registration (409). `generation_start`,
  `majority_ack`, `lease_free_reads`, `jump_hash_routing` and `atomic_commit`
  use it.
  Postgres gains `nodes.features` and a `fleet_features` table; on Raft the
  control plane keeps features and accepts a finalize only once every member
  is at metadata version 2.

- **Operator moves report their zone impact.** `POST /v1/shard-moves` answers
  `zones_before` and `zones_after` when brokers report zones, takes
  `"dry_run": true` to decide a move without starting it, and logs a move that
  narrows a shard's spread as a warning instead of refusing it.
  `felix-controlplane admin move` gains `--dry-run` and prints the zones.
- **The Helm chart runs brokers per zone.** `broker.zones` renders one broker
  StatefulSet per zone, pinned to its nodes and setting `FELIX_NODE_ZONE`, with
  one disruption budget across all of them.
- **Pipelined publishes.** A client that offers `FEATURE_PUBLISH_PIPELINE` is
  granted a per-connection `publish_window` in `auth_ok`
  (`FELIX_BROKER_PUBLISH_WINDOW`, default 256, `0` to turn off). The broker
  answers that client's acked publishes on each stream in request order and
  stops reading its publishes while the window is full. The Rust client offers
  it and caps each connection at the window, and
  `IdempotentProducer::publish_batches` keeps up to 64 batches in flight,
  re-sending from the first unanswered one after a failure. Older clients see
  no change.
- **Connection-fault conformance scenarios.** A catalogue scenario can carry a
  `step` that drops, resets or stalls the client's link mid-publish or
  mid-subscribe. `felix_conformance::link` is the UDP interposer that does it;
  `felix-cluster client-fixture` serves one at `link_addr`, breaks it on
  `POST /link`, and lists the steps under `faults`. The protocol suite runs
  them with the Rust client, and the Python and TypeScript suites run them in
  CI. A subscription must resume with no gap or raise; ending as if the stream
  had finished fails.
- **Placement spreads a shard's copies across zones.** A broker registers
  the failure domain it is in with `FELIX_NODE_ZONE` (the node's new optional
  `zone`). Followers go to zones the shard has no copy in, drains and
  rebalances never narrow a shard's zones when they can avoid it, and a
  follower sharing a zone is replaced by one in a missing zone once a broker
  there has room. Where the copies cannot be spread they are placed anyway,
  with a warning and `felix_shards_zone_unspread`. A broker without a zone
  shares one with nobody, so clusters that report none are placed as before.
  Postgres gains a nullable `nodes.zone` column.
- **A promoted leader fences a majority before it serves.** A broker promoted
  to lead a stream shard now waits in a `fencing` phase: it sends `Fence` to
  every replica, opens once a majority (itself included) has persisted its
  generation, and first takes the log of the replica furthest ahead by
  (last generation, length) with the new `ReplicateFetch` (kind 31,
  capability `TAIL_FETCH`). A deposed leader's ships are then refused by that
  majority even where the control plane never reached the follower. Applies
  only when every replica offers both capabilities; otherwise the shard opens
  on the lease as before, except that under `majority_ack` a stream shard
  never opens on the lease.
  `felix_broker_promotions_opened_total{path}` says which. A replica that
  takes `Fence` persists the leader's generation before it answers with its
  log end, commit offset and last record's generation, and refuses every
  older leader from then on. Brokers offer capability bits in the peer
  handshake (`HelloCapable`, kinds 27 and 28), and a peer that did not offer
  `FENCE` is never sent one; `FELIX_INTERNAL_FENCE=false` withdraws the offer.
  Until `majority_ack` is finalized, acknowledgements still go by the report
  and the lease. Each peer connection opens one more stream, for the
  handshake and the fence's requests only, so they never wait behind a
  forwarded publish. (#794, #798)
- **Clients can offer the `felix/1` ALPN.** `felix_client::quic_client_config`
  builds the QUIC TLS config and offers `felix/1` when asked; the Python
  (`offer_alpn=True`) and TypeScript (`offerAlpn`) clients expose the same
  switch. Off by default, since a broker older than ALPN support refuses a
  client that offers one. Before this no shipped client could connect to a
  broker with `FELIX_TLS_REQUIRE_ALPN=true`.
- **The licence split is checked on the dependency graph.**
  `scripts/check_license_graph.py`, run by `task publish:check`, fails if an
  Apache-2.0 or MIT first-party crate has a normal or build dependency, direct
  or transitive, on an AGPL one.
- **Advisories reach the vendored `kafka-protocol`.** A patched-in path crate
  has no registry source, so cargo-deny skipped it. `vendor/VENDORED.toml`
  records the upstream version (0.18.0) and `task deny` checks advisories
  against it, failing if the record and the vendored copy disagree.

- **Kafka producers can write to durable streams.** `Produce` (v3-9) on the
  Kafka listener decodes v2 record batches, compressed with gzip, snappy, lz4
  or zstd, and publishes them through the broker's publish path on the shard's
  leader, with `stream.publish` checked as for a QUIC publish; any other broker
  answers `NOT_LEADER_OR_FOLLOWER`. `acks=all` waits for the stream's own
  consistency: a majority on a `Quorum` stream, the leader on a `Leader` one.
  `InitProducerId` gives idempotent producers a Felix producer id, and the new
  `Broker::publish_records_idempotent` stores each record as a one-record
  producer batch so Kafka's per-record sequences are the log's own: a batch
  re-sent after a failover or a move is answered with its original offset.
  Transactions are refused with `TRANSACTIONAL_ID_AUTHORIZATION_FAILED` and a
  message; legacy v0/v1 message sets with `UNSUPPORTED_FOR_MESSAGE_FORMAT`.
  Keys and headers are dropped and counted; producer timestamps are dropped
  (a record's timestamp is its append time). New metrics:
  `felix_kafka_produce_records_total`, `felix_kafka_produce_bytes_total`,
  `felix_kafka_produce_duplicate_records_total`,
  `felix_kafka_produce_errors_total` and `felix_kafka_produce_dropped_total`.
  `FELIX_KAFKA_ANONYMOUS_TENANT` now allows writes as well as reads. The
  docs-site page "Reading with Kafka Clients" is now "Kafka Compatibility".

- **Kafka consumers can read durable streams.** A broker started with
  `FELIX_KAFKA_LISTEN` serves the Kafka protocol for consumers that
  assign their own partitions: kcat, librdkafka programs and Java
  `KafkaConsumer`s. A durable stream is topic `<namespace>.<stream>`, partition
  N is shard N, and offsets are Felix's log offsets. It speaks `ApiVersions`,
  SASL/PLAIN (tenant id as username, Felix token as password, reads checked as
  `stream.subscribe`), `Metadata`, `ListOffsets` and a long-polling `Fetch`,
  and a consumer follows a partition to its new leader after a move or
  failover. `FELIX_KAFKA_ADVERTISE_ADDR`, `FELIX_KAFKA_TLS` (on by default,
  with the broker's certificate), `FELIX_KAFKA_ANONYMOUS_TENANT`,
  `FELIX_KAFKA_DEFAULT_NAMESPACE` and `FELIX_KAFKA_MAX_CONNECTIONS` configure
  it. Each broker registers its advertised address as the node's new
  `kafka_addr` field so any broker can name any partition's leader; migration
  `0018_node_kafka_addr.sql` adds the column. Consumer groups are refused:
  `FindCoordinator` answers `GROUP_AUTHORIZATION_FAILED` with a message saying
  to assign partitions, so a group consumer fails with a reason instead of
  hanging. Metrics are under
  `felix_kafka_*`. `docs/kafka-compatibility.md` replaces the spike write-up,
  and the spike crate under `spikes/` is removed.

- **Streams can be kept in a region.** A stream created with `"region"` has its
  leader and every replica only on brokers in that region, or in one the new
  directional allowlist `FELIX_REGION_BRIDGES` (`source>dest` pairs) bridges it
  to: on first placement, rebalancing and drain moves, follower replacement and
  failover. A copy found outside, after a broker's region changes or a bridge is
  removed, is moved back in; with no broker in an allowed region the shard is
  left unplaced rather than placed elsewhere. An operator move out of the
  region is refused with `region_not_allowed`. Brokers read the same
  `FELIX_REGION_BRIDGES` and forward only to leaders in bridged regions,
  refusing the rest as `shard_unavailable` with the new reason
  `region_not_routable` instead of `owner_unavailable`. Streams without a
  region, and every cache, are placed as before. Migration
  `0017_stream_region.sql` adds a nullable `streams.region` column.

- **Consumer-group calls follow the shard's leader.** `ClusterClient` gains
  `group_poll`, `group_poll_wait`, `group_ack`, `group_nack`,
  `group_dead_letters`, `group_discard` and `group_redrive`, which follow the
  broker's `NotLeader` redirect to the shard's leader and remember it. The
  Python and TypeScript clients' group calls now use them, so they no longer
  fail with `ShardUnavailableError` (`not_leader`) when connected to a broker
  that does not lead the shard, or after a shard move. `Client`'s group calls
  still return `NotLeaderError` rather than follow it.

- **A broker hands its shards off before it stops.** On SIGTERM a
  clustered broker turns readiness off, drains itself through the control
  plane and keeps serving until it leads no shard, then shuts down as
  before, so a rolling restart moves shards instead of failing them over: no
  publish is refused and subscriptions follow the shard. Bounded by
  `FELIX_SHUTDOWN_HANDOFF_TIMEOUT_MS` (default 30 s, `0` turns it off);
  skipped when there is nobody to hand to or the control plane does not
  answer, and ended early by a second signal. Metrics:
  `felix_broker_shutdown_handoffs_total{outcome}`,
  `felix_broker_shutdown_handoff_shards_total`,
  `felix_broker_shutdown_handoff_duration_ms`. The Helm chart adds
  `broker.shutdown.handoffTimeoutMs` and counts it in the derived grace
  period; a grace period set by hand must now cover it too.
- **Cache, counter and consumer-group operations are no longer refused during
  a shard move.** A cache put, delete or read and a counter add or read that
  arrives between a move's fence and its cut-over is held and sent to the new
  owner, as a publish already was, on the broker it reached and on an owner a
  forward reached. A consumer-group poll, ack, nack or dead-letter change is
  held and then answered with `NotLeader` naming the new owner, which
  `ClusterClient::group_sharded` follows; group operations are still served
  only by the shard's leader. A group poll waiting for records when its shard
  moves away now answers with no records instead of an error. Bounded by the
  same `FELIX_SHARD_MOVE_HOLD_MS` and `FELIX_SHARD_MOVE_HOLD_MAX`.
- **`routable` in the node listing.** `GET /v1/nodes` now says whether other
  brokers may send a node requests for the shards it leads: live or draining,
  heartbeat inside the window. Brokers forward on it instead of on
  `eligible`, so writes through another broker to a draining broker's shards
  are no longer refused before each shard's turn to move.

- **Idempotent producers keep their sequences across a leader change**
  (#608). On a durable stream each record of a producer's batch is now stored
  with its producer id and sequence, and replicated with them, so a leader
  promoted after a failover, a planned move's destination and a restarted
  broker answer a re-send of the batch in flight from the records they hold,
  and the producer carries on instead of being refused as `unknown_producer`.
  A batch whose leader stopped partway through it is finished by the re-send
  rather than written twice. A producer is remembered while any of its
  batches is in the log, so retention now decides when one is forgotten, on
  every replica alike. In-memory streams keep sequences in the leader's
  memory as before. Opening a shard reads no more than before: the producer
  state is saved at each rollover and the rest comes from the active segment
  recovery already scans. New metric `felix_storage_producer_state_rebuilt_total`
  counts opens that had to read sealed segments to rebuild it.
- **Subscriptions follow a moved shard.** A broker that stops serving a shard
  now ends each of its subscriptions and cache watches with a final
  `shard_moved` frame: the offset to resume from, the broker taking the shard
  when known, and the generation that moved it. Only a client that offers
  `FEATURE_SHARD_MOVED` (`0x1000`) gets it; any other sees the stream end byte
  for byte as before. For a durable stream `resume_from` is exact, so resuming
  at `max(last delivered + 1, resume_from)` neither repeats nor skips a record.
  A `ClusterClient` subscription does that itself: it resubscribes on the new
  owner, retrying until the move has cut over, and an in-memory stream resumes
  at the new owner's tail. A `Client` subscription ends with
  `Subscription::shard_moved()` set, and cache watches deliver
  `CacheWatchItem::ShardMoved`. Sharded subscriptions and watches report
  `ShardEvent::ShardMoved` and `ShardedCacheWatchItem::ShardMoved`. Python and
  TypeScript subscriptions follow too, and surface the move as `ShardMoved` /
  `CacheWatchShardMoved` (Python) and `shardMoved` (Node). See "Shard moves" in
  `docs/protocol.md`.
- **Publishes are not refused while their shard moves.** A publish that
  reaches a broker between a move's fence and its cut-over is held, before it
  is accepted, until the broker's routes show the new owner, and is then sent
  there. It is refused only if the move takes longer than
  `FELIX_SHARD_MOVE_HOLD_MS` (default 2000) or `FELIX_SHARD_MOVE_HOLD_MAX`
  (default 1024) publishes are already waiting, with `shard_unavailable` and
  the new reason `moving` (retry class `retry`, with a `retry_after_ms` hint).
  New metrics `felix_broker_shard_move_held_total`,
  `felix_broker_shard_move_hold_seconds` and
  `felix_broker_shard_move_hold_refused_total{reason}`.
- **A move's destination does not count toward the quorum while it copies.**
  A `Quorum` publish waits for a majority of the replicas the stream asked for,
  not for the copy, and the copy is shipped in slices so it never holds a
  replication pass for long.
- **Shard moves are paced.** Every copy holds a move slot, including a
  follower being replaced on a draining broker, which is now copied in beside
  the follower it replaces (named `joining`) and seated once it has caught
  up, so a shard never drops below its replication factor while it fills.
  `FELIX_SHARD_MOVES_MAX_PER_NODE` bounds copies into or out of one broker.
  Drains get slots before rebalancing. A move fences once its destination is
  within `FELIX_SHARD_MOVE_FENCE_MAX_LAG_RECORDS` (default 1000) of the
  leader's tail rather than exactly level, which under steady writes it may
  never be; replica reports carry the leader's tail (`leader_offset`) for
  this. A move that has not reached its fence within
  `FELIX_SHARD_MOVE_TIMEOUT_MS` (default 30 min) is abandoned as a
  `timed_out` step, counted in `felix_shard_moves_timed_out_total`, and waits
  behind other shards for its next slot; a fenced move is always finished.
  On the broker, `FELIX_SHARD_MOVE_BYTES_PER_SEC` limits what a leader ships
  to move destinations that the quorum does not need
  (`felix_broker_replication_move_throttled_bytes_total`). Migration
  `0014_shard_move_pacing` adds the assignment and report columns.
- **Operators can steer shard moves.** `GET /v1/shard-moves` lists the moves
  in progress with their step, the reason they started (`drain`, `balance`,
  `operator`, `replace`, stored as `move_reason` on the assignment), start
  time and lag; `GET /v1/placement/plan` shows what the next placement pass
  would do without doing it. `POST /v1/shard-moves` starts a move to a named
  broker, held to the move limits. `DELETE
  /v1/shard-moves/{tenant_id}/{namespace}/{name}/{shard}` cancels one: before
  the fence the destination is dropped; after it the fenced leader serves
  again at a new generation (`retake`) with every write it accepted, and held
  publishes and followed subscriptions find it again; after the cut-over it is
  a 409. `POST /v1/placement/pause` and `/resume` stop and restart
  placement's own moves on every instance; moves in flight finish, and new
  shards and failovers are still placed. Reads take `node.view:cluster:*`,
  changes `node.manage:cluster:*`. `felix-controlplane admin` does the same
  from a shell (`moves`, `plan`, `move`, `cancel`, `pause`, `resume`, with
  `--json`). Migration `0015_operator_moves` adds `move_reason` and the
  `placement_settings` table; the Raft backend gains a `set_moves_paused`
  command, which an older member refuses. `felix_shard_move_steps_total`
  gains the `cancel` and `retake` steps.

- **Faster shard move switch-over, control-plane side.**
  `GET /v1/shard-assignments/changes` takes an optional `wait_ms`: with
  nothing newer than `since`, the request waits up to that long (capped at
  25 s) and answers as soon as a change lands. It holds no store connection
  while waiting, and without `wait_ms` it behaves exactly as before. A replica
  report that a move is waiting for (a drained leader, or a caught-up staged
  successor) now wakes placement at once instead of at its next tick; wakes
  coalesce and one pass runs at a time. New histograms
  `felix_shard_move_duration_seconds` and `felix_shard_move_fence_seconds`
  time moves from the steps each control-plane instance writes.

- **Typed error codes on the client wire.** A client that offers
  `FEATURE_ERROR_CODES` (`0x0800`) gets a `code`, a `retry` class and an
  optional `detail` on every `error` and `publish_error`, and on a failed binary
  publish ack when it also offers `FLAG_BINARY_PUBLISH_ACK_CODE` (`0x0200`). The
  retry class says whether the request may have been applied: a quorum timeout
  is now `quorum_timeout` with `outcome_unknown`, distinct from a refusal, and
  `shard_unavailable` names its reason. An unknown code decodes with its retry
  class instead of failing the frame. Clients that do not offer the bit get
  byte-identical frames. A broker that is draining now answers `auth` on a new
  control stream with `draining` for clients that offered the bit. The Rust
  client offers it and exposes the code on `felix_client::BrokerError`. See
  "Error codes" in `docs/protocol.md`.

- **The Rust `ClusterClient` acts on the broker's error codes.** Retry,
  reroute or fail is decided by the retry class instead of by matching the
  message. A cached shard owner that answers `shard_unavailable` (including
  `fenced`), `draining` or `not_leader` is forgotten and the publish goes to
  the entry broker at once, from `publish` too, since nothing was applied.
  `outcome_unknown` is never re-sent by `publish`; `publish_at_least_once` and
  the idempotent producer re-send it. `retry_after` honours `retry_after_ms`,
  and `not_found` is retried for 5 s from the first one rather than for the
  whole attempt budget. A fatal code such as `invalid_request` is no longer
  retried. `publish` reconnects only on `draining` or a dead connection, not on
  every coded refusal. A subscribe or cache-watch refusal is now a typed
  `BrokerError` (it was the debug text of the frame), and a subscribe, cache
  watch or group request whose redirect target answers `shard_unavailable`
  goes back to the entry broker once. Peers that did not negotiate codes get
  the old handling.

- **Python and TypeScript errors carry the broker's error code.** Both have
  `code`, `retry` and `detail`. The class is chosen from the code when
  the broker sent one, and from the message only when it did not. New classes:
  `ShardUnavailableError` (`shard_unavailable`, `not_leader`; retryable),
  `OverloadedError`, and `OutcomeUnknownError` (`quorum_timeout`,
  `leadership_lost`, `unacknowledged`, or anything sent as `outcome_unknown`);
  a draining broker is a `ConnectionError`. In TypeScript, `retryable` follows
  the broker's retry class when there is one, so a `NotFoundError` sent as
  `retry_after` is now retryable. Two conformance scenarios,
  `error.shard_unavailable_is_retryable` and
  `error.quorum_timeout_is_outcome_unknown`, hold both bindings and the Rust
  client to this, against faults `felix-cluster client-fixture` now serves on
  a localhost control endpoint (`POST /fence`, `/partition`, `/heal`).

- **Online shard rebalancing** (#130). A shard whose leader is alive is now
  moved instead of reassigned. The control plane stages the destination as a
  replica and lets the leader catch it up. Once the copy is close to the
  leader's tail it fences the leader (the assignment goes `draining`, and a
  broker never serves a draining assignment), waits for the leader's drained
  report, and only then names the destination leader at a new generation.
  Each step is an assignment write, so any control-plane instance resumes a
  half-done move from the store.

  Two triggers. A drained broker (`POST /v1/nodes/{id}/drain`) hands off
  everything it leads and is replaced as a follower wherever it holds a copy,
  so it can then be deleted. A broker leading more than its share of shards
  gives them to one under its share, which is what makes a broker that joins
  a running cluster take work. A cluster where a control-plane restart left
  every shard on the first broker to register now corrects itself. Moves only
  go from over share to under share and count moves in flight as done, so
  placement converges instead of oscillating. `FELIX_SHARD_MOVES_MAX_CONCURRENT`
  bounds moves in flight, one by default.

  A destination that dies before it leads is passed over; a leader that dies
  mid-move is an ordinary failover with the destination as a candidate.
  Writes that arrive between the fence and the new owner opening are held and
  sent on (see "Publishes are not refused while their shard moves"). Real-process tests cover drain, join, a destination dying
  mid-transfer, a drain and a join at once, and publishes arriving throughout.

  The fence is model-checked. `docs/formal/FelixShardHandoff.cfg` adds the
  planned move to the TLA+ spec and explores 2.7M states without a
  violation; `FelixShardHandoffNoWait.cfg`, which cuts over as soon as the
  fence is written, finds two brokers serving one shard in seven steps.

  The assignment carries an optional `successor`, the replica report an
  optional `drained`; both are omitted when unset, so nothing changes on the
  wire for a cluster that never moves a shard. Postgres gains migration
  `0012_shard_moves`. `felix_shard_move_steps_total{step}` and
  `felix_shard_moves_waiting` report progress. The harness gained `add_node`,
  `drain_node`, `undrain_node` and `drain_until_empty`.
- **A broker can bind several client listeners.** `FELIX_QUIC_LISTENERS`
  binds that many QUIC listeners on consecutive ports from the
  `FELIX_QUIC_BIND` port, each with its own socket and accept loop. A broker
  with more than one names their ports in `auth_ok` (`listener_ports`,
  omitted otherwise), and the client spreads its publish, cache and event
  pools over them, always keeping the host it dialled. The Helm chart gains
  `broker.ports.listeners` (default `1`) and refuses to render if
  `broker.ports.internal` falls inside the range. See Changed for the default
  count. (#595)
- **`ClusterClient` sends publishes straight to the shard's owner.** It
  learns each shard's owner from the publish ack and sends later batches
  there, keyed or not, instead of having the entry broker forward every one.
  It falls back to forwarding when the owner is unknown or unreachable.
  `felix_client::publishes_forwarded()` counts acks that came back forwarded.
  (#600)
- **`PATCH` and `DELETE /v1/nodes/{id}`.** Both were documented but answered
  405. `PATCH` changes a node's region, labels, capacity, or lifecycle
  between `live` and `draining` (which cancels a drain); it cannot mark a
  down node live. `DELETE` needs `node.manage` on `cluster:*` and is refused
  with 409 while the node is live or draining or any shard still names it.
  (#644)
- **`FELIX_SHUTDOWN_PREDRAIN_MS`.** A stopping broker keeps accepting
  connections for this long after `/ready` turns false, so a load balancer
  polling `/ready` notices first (default `0`; a second SIGTERM ends the
  wait). In Kubernetes the chart's preStop sleep already does this. (#645)
- **A cache can be created with `Quorum` consistency.** `Cache` and
  `CacheCreateRequest` gain `consistency` (`Leader` or `Quorum`, default
  `Leader`), set at creation only. On a `Quorum` cache a put, delete or
  counter update is acknowledged once a majority of the shard's replicas hold
  it, and survives the loss of its leader. Postgres migration
  `0013_cache_consistency.sql`. `felix_broker::CacheMetadata` gains a
  `consistency` field. (#648, #750)
- **One consumer group across every shard of a stream.**
  `ClusterClient::group_sharded` returns a `ShardedGroup` that finds each
  shard's leader by following redirects, polls the shards in turn, and sends
  acks and nacks to the right leader. Ordering holds per shard. A broker now
  answers group requests for a shard it does not lead with `NotLeader` to
  clients that offer `FEATURE_REDIRECT`; a client that offered the bit but
  predates this sees an unexpected-answer error instead of the old refusal.
  (#649)
- **The Rust client refreshes its token for streams opened after connect.**
  `ClientConfig::token_provider` is asked for a token whenever a stream
  authenticates, and overrides `auth_token`. `RefreshingToken` wraps a fetch
  function and refreshes once two thirds of the token's life has passed. Before,
  subscriptions, watches, group requests and reconnects failed once the
  connect-time token expired. (#652)
- **Watch a cache prefix across every shard.**
  `ClusterClient::watch_cache_sharded` and `watch_cache_sharded_retained` open
  one prefix watch per shard on its owner and merge them. A retained watch
  emits `StateComplete` once every shard has delivered its retained values,
  and `resume_offsets()` gives one offset per shard. New request
  `cache_shards`, feature bit `FEATURE_CACHE_SHARDS` (`0x0400`) and
  `Client::cache_shards`. Rust only for now. (#654)
- **A resumed subscription reports where it joined.** A subscribe with a
  start position on a durable stream answers `subscribed` with `start_offset`
  (the first record delivered) and `live_offset` (the tail when it was
  registered), to clients that negotiated `FLAG_EVENT_BATCH_OFFSETS` only.
  `Subscription::start_offset()` and `live_offset()` expose them. (#655)
- **Idempotent publishes use the binary frame.** The negotiated flag
  `FLAG_BINARY_PUBLISH_IDEMPOTENT` (`0x0100`) carries a producer id and
  sequence on an acked binary publish. `Publisher::publish_idempotent_batch`
  uses it when the broker offers it and falls back to JSON otherwise. (#656)
- **A different batch under a reused producer sequence is refused.** A leader
  answered any batch under a sequence it already held as a duplicate, so a
  producer that reused a sequence got `ok` for data never written. Each held
  batch now keeps a digest of its payloads, and a mismatch is refused with
  reason `sequence_reused` to clients that offer `FEATURE_SEQUENCE_REUSED`
  (`0x4000`); older clients still get the duplicate answer. The Rust
  `IdempotentProducer` offers it. (#764)
- **Brokers negotiate the `felix/1` ALPN.** Client listeners select `felix/1`
  when offered and refuse clients that offer only other protocols. Clients
  that offer none are accepted unless `FELIX_TLS_REQUIRE_ALPN=true`. (#751)
- **Unknown requests get an answer instead of a closed stream.** A client that
  offers `FEATURE_UNSUPPORTED` gets `unsupported` for a request type the
  broker does not know, and the stream stays open. (#751)
- **Brokers can serve a real certificate and require client certificates.**
  `FELIX_TLS_CERT`/`FELIX_TLS_KEY` serve a certificate from files, re-read
  every 30 s. `FELIX_TLS_CLIENT_CA` makes the QUIC and Kafka listeners
  require client certificates. Without a certificate the broker still
  generates a self-signed one and warns; `FELIX_TLS_REQUIRE_CERT=true` refuses
  to start instead. Helm: `broker.clientTls.*`. The Python and TypeScript
  clients cannot present client certificates yet. (#739)
- **The control-plane API can serve TLS.** `FELIX_CONTROLPLANE_TLS_CERT` and
  `FELIX_CONTROLPLANE_TLS_KEY` (or `tls:` in the config file) serve the REST
  API over TLS, reloaded on rotation. Brokers and `felix-controlplane admin`
  trust a private CA from `FELIX_CONTROLPLANE_CA`. Helm:
  `controlplane.tls.*`. (#739)
- **Per-IP connection caps and Kafka pre-auth limits.**
  `FELIX_MAX_CONNECTIONS_PER_IP` (default 512, `0` unlimited) caps QUIC
  connections from one source address per broker, and
  `FELIX_KAFKA_MAX_CONNECTIONS_PER_IP` (default 128) does the same on the
  Kafka listener, where requests before SASL are capped at 64 KiB and SASL
  must finish within `FELIX_KAFKA_AUTH_TIMEOUT_MS` (default 10 s). Clients
  behind one NAT or proxy address may need a higher cap. (#749)
- **Per-tenant publish quotas.** `FELIX_TENANT_PUBLISH_BYTES_PER_SEC` and
  `FELIX_TENANT_PUBLISH_MSGS_PER_SEC` (default `0`, unlimited) set a
  per-tenant token bucket on each broker, with `FELIX_TENANT_PUBLISH_BURST_MS`
  (default 1000) and per-tenant overrides in `FELIX_TENANT_PUBLISH_QUOTAS`
  (`tenant:bytes:msgs,...`). An acked publish over quota is refused as
  `overloaded` with reason `tenant_quota` and `retry_after_ms`; Kafka produce
  is throttled with `throttle_time_ms`. (#749)
- **Per-tenant metrics.** `felix_tenant_published_{messages,bytes}_total` and
  `felix_tenant_delivered_{messages,bytes}_total`. Tenants past the first
  `FELIX_TENANT_METRICS_MAX` (default 100) share the label `_overflow`. (#749)
- **Control-plane listings are paged.** Tenants, namespaces, streams, caches,
  nodes, shard assignments and the RBAC listings take `limit` (1-10000,
  default 1000) and `cursor`, and carry `next_cursor` when more remain.
  **Breaking:** a caller that ignores `next_cursor` now sees only the first
  1000. The RBAC listings still return a bare array when called with neither
  parameter. (#767)
- **Consistent backups across brokers.** `felix-controlplane admin
  backup-point <name>` records one committed offset per shard log from each
  leader after a single barrier, and writes a JSON manifest. Brokers serve
  the offsets at `GET /backup/offsets` on the metrics listener. After copying
  the leaders' shard directories, `felix-broker restore-point --point FILE`
  cuts every copied log back to the point, offline. (#799)
- **Giving up a durable shard's records is an explicit step.**
  `POST /v1/placement/abandon/{tenant_id}/{namespace}/{name}/{shard}`
  (`?kind=cache` for a cache) or `felix-controlplane admin abandon` lets
  placement move a shard it is holding for a dead owner (see Changed). It
  needs `node.manage:cluster:*` and is refused with 409 unless placement is
  holding the shard. (#728)
- **The Helm chart forms a Raft group once, and can encrypt the peer port.** A
  post-install hook creates the ConfigMap `<fullname>-controlplane-raft-formed`
  once the API is ready; members start with
  `FELIX_RAFT_INITIAL_CLUSTER_STATE=new` only while it is absent, so a member
  that later loses its volume waits instead of starting an empty group.
  `bootstrapTimeoutSeconds` (default 270) bounds the hook; keep
  `helm --timeout` above it. `controlplane.storage.raft.tls.*` turns on peer
  mTLS. A new NetworkPolicy (`controlplane.networkPolicy.enabled`, on by
  default under Raft) admits the peer port only from members and
  `raftPeerFrom`; add a migration tool's pods there. (#761)

### Changed

- **Durable publishes queued on one shard are written as one append.** When
  an executor takes a durable publish, it also takes the plain publishes
  queued behind it on the same shard (up to 64, or 1 MiB) and claims them
  together: one write, one flush wait and one fanout, with each publish still
  answered with its own offset, in order. The fence is checked per publish; a
  failed append or flush fails every publish in the claim.
  `felix_broker_publish_claim_jobs` reports the group size. Group commit
  waiters now also watch the durable bound, so one flush wakes all of them at
  once instead of one at a time through the flush lock.

- **A lone subscriber event is sent without waiting for a batch.** A
  subscription batch takes what is already queued and flushes at once; it
  waits up to `FELIX_EVENT_BATCH_MAX_DELAY_US` for more only after the
  previous batch found events queued behind its first. With one message in
  flight, delivery no longer sits out the batch delay. (part of #926)

- **Breaking: the broker's default listener count follows its cores.** With
  `FELIX_QUIC_LISTENERS` unset, a broker binds `max(1, min(cores / 2, 4))`
  client listeners, using the cores it may run on (cgroup limits included).
  The count is shortened so the range stops before `FELIX_INTERNAL_BIND`, so
  a cluster member on the default ports keeps one. An explicit value still
  wins. A container that publishes only port `5000`, or remaps it, needs
  `FELIX_QUIC_LISTENERS=1`, because clients dial the advertised ports. The
  Helm chart still sets the count (default `1`), since it must list the ports.
  (#720)

- **Binary publish payloads are no longer copied on decode.**
  `felix_wire::binary::PublishBatch.payloads` is now `Vec<Bytes>`, each
  record a slice of the frame it arrived in, which drops one copy and one
  allocation per record on the broker's ingest path. A retained record keeps
  its whole frame alive. The broker reads frame bodies with quinn's
  `read_chunks`, taking up to 32 chunks per call instead of one; bytes read
  past a frame wait in the new `serving::quic::FrameScratch`, which replaces
  the `BytesMut` argument of `read_frame_limited_into` and
  `read_message_limited` and must stay with one stream. The encoders still
  take `&[Vec<u8>]`.

- **aws-lc-rs is the only TLS crypto provider.** `ring` is gone from the
  build: quinn, rcgen and reqwest now use aws-lc-rs, which rustls and
  jsonwebtoken already did. The broker and control plane install it as the
  process-wide rustls default at startup. reqwest moves to 0.13, so HTTPS
  calls to the control plane and to IdPs are verified against the system
  trust store (plus `FELIX_CONTROLPLANE_CA`) instead of a bundled copy of
  the Mozilla roots; the container images already ship `ca-certificates`.

- **Replication and the broker-to-broker transport are their own crate,
  `felix-replication`.** `felix_broker_service::peer` is now
  `felix_replication::peer`, and `felix_broker_service::replication::*` is at
  the root of `felix_replication`. `ShardKey` and `ShardKind` are defined there
  and still re-exported from `felix_broker_service::shards`. No behaviour
  change.

- **`ClusterClient` holds one connection per broker.** Every role a broker
  plays (entry, shard owner, redirect target, producer leader) shares one
  client, and every stream to it is multiplexed on one QUIC connection, where
  each role used to open a full `Client` of 20 connections. More open only
  when the streams on it saturate, up to `cluster_conn_pool`
  (`FELIX_CLUSTER_CONN_POOL`, default 8); `cluster_streams_per_conn`
  (`FELIX_CLUSTER_STREAMS_PER_CONN`, default 1024) sets the stream budget.
  `ClusterClient::connections_per_node` and `Client::connection_count` report
  the counts. `Client::listeners_in_use` now returns a `Vec`.

- **`felix-conformance` is AGPL-3.0-only.** It links the broker, storage and
  authz crates to run its suite, so a build of it was AGPL whatever its label
  said. It is not published; running `verify` over a client's results puts no
  obligation on that client.

- **OTLP tracing export is off unless an endpoint is set.** The broker and the
  control plane used to install the OpenTelemetry layer unconditionally, so a
  deployment with no collector exported to `localhost:4317` and logged a
  failed export for every batch. Set `OTEL_EXPORTER_OTLP_ENDPOINT` (or
  `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT`) to turn it on.

- **IdP group claims are always prefixed.** A group claim value `X` now maps to
  the RBAC subject `group:X` even when `X` already starts with `group:`, so an
  IdP group named `group:operators` is no longer treated as the `operators`
  group. Where an IdP was set up to emit pre-prefixed values, rename the
  groupings (`group:group:<name>`) or emit the bare name.

- **Token exchange and refresh refusals are counted.** Both now land in
  `felix_controlplane_auth_rejected_total`; unusable refresh tokens use the new
  `refresh_refused` reason. The refresh replay, bad-secret, revoked and issued
  counters are now in the control plane's metrics table.

- **Breaking for Rust callers: `MovePolicy` is no longer `Copy`.** It gains
  `regions`, `max_per_node`, `fence_max_lag_records`, `timeout_millis`,
  `restore_after_millis` and `paused`; clone it where it was copied. The
  control-plane config holds it as `shard_moves`. The control-plane `Stream`
  model gains `region: Option<String>`, and the broker's `MembershipConfig`
  gains `region_bridges`.

- **Cache watches follow a moved shard.** `ClusterClient::watch_cache` and
  `watch_cache_retained` now return a `ClusterCacheWatch` (and take
  `self: &Arc<Self>`). When the shard moves it hands out
  `CacheWatchItem::ShardMoved` as a notice and reopens the watch on the new
  owner at `max(offset after the last change, resume_from)`, so the caller
  no longer reopens it and sees no change twice or missing. A sharded cache
  watch follows each shard the same way; `ShardedCacheWatchItem::ShardMoved`
  now means the shard is being followed, and a `ShardClosed` follows if it
  could not be. The Python and TypeScript watches follow too. A `Client`
  watch still ends with the frame.
- **A drain moves leaders before it replaces followers.** Move slots on a
  draining broker go to the shards it leads first, then to its follower
  copies, so with the default limit of one a follower's copy no longer holds
  the slot while the broker's leaderships wait.
- **Online rebalancing is marked done** on the status page. The row now
  cites the tests behind each claim. Load-aware placement has its own row. Pages that still said a
  move refuses publishes or ends subscriptions rather than letting them
  follow were corrected, and the docs-site semantics page no longer says a
  cache cannot declare `Quorum` or that metadata lives only in Postgres.
- **Breaking for downgrades: storage format v3.** A record's length word now carries two flag bits
  and, for the first record of an idempotent producer's batch, a 20-byte tag
  (see `docs/storage-format.md`, "Producer marks"). v2 segments are still read
  and an unmarked record is byte for byte a v2 record, but new segments are
  written as v3, which a v2 build refuses to open: downgrading past this needs
  the data directory discarded. A shard directory may also hold a `producers`
  snapshot beside `epochs`.
- **Storage format v4.** The generation-start record is flag bit 29 of a
  record's `payload_len`, and only a v4 segment may hold one. Segments stay
  v3 until a log's first generation-start record, so an upgrade stays
  reversible until `generation_start` is finalized; after that an older build
  cannot open the logs. v2 and v3 segments are still read. No migration is
  needed. (Format v5, for commit records, is under "Atomic commits".)
- **Internal protocol kind 25, `ReplicateMarkedRecords`**, ships records
  together with their producer marks. A batch without marks still travels as
  `ReplicateRecords`, unchanged; a follower that predates the kind refuses it
  and is halted rather than storing records without their marks. The API
  changed with it: `ReplicateRecords` has a `marks` field, `batch_checksum`
  takes the marks, `AppendRecord` and `LogRecord` have a `mark`, and
  `felix_broker::replication::apply` takes the marks.
- **Breaking for Rust callers of the control-plane crate:** `AppState` has a
  `move_policy` field, `ShardAssignment` a `move_reason` field, and
  `ControlPlaneStore` the `moves_paused` and
  `set_moves_paused` methods. `Default::default()` fills the fields.
- **Breaking for Rust callers: `ClusterClient::subscribe` and `subscribe_from`
  take `self: &Arc<Self>` and return a `ClusterSubscription`** instead of a
  `(client, Subscription)` pair, so the subscription can follow its shard.
  `ShardEvent` is `#[non_exhaustive]`, and `CacheWatchItem` and
  `ShardedCacheWatchItem` have a new `ShardMoved` variant, so exhaustive
  matches need an arm. On the broker, `Broker::end_subscriptions` and
  `CacheWatchHub::end_shard` take an optional argument saying where the shard
  went.
- **`max_shards` caps roles when choosing a move's destination.** It was
  compared against leaders only, so a node full of follower roles could be
  given a shard to lead. Placement's load now counts existing followers too.
- **A replica report leaves out followers the leader could not reach**, as it
  already left out halted ones, so an unreachable move destination is never
  fenced on its last position.

- **Breaking for TypeScript callers: `err.code` is now the broker's error
  code.** It used to hold this client's own kind (`FELIX_AUTH`,
  `FELIX_CONNECTION`, …), which moves to `err.kind`. `code` now matches the
  Python exceptions and the protocol (`forbidden`, `shard_unavailable`, …) and
  is `undefined` when the broker sent no code, as are `retry` and `detail`;
  `kind` is always set. Code that switched on `err.code === "FELIX_AUTH"`
  should switch on `err.kind`, or on the class.

- Fresh placement bounds leaders as well as roles. With a replication factor
  equal to the node count every node holds a role for every shard, so the
  role bound was satisfied with every leader on one node, and the new
  rebalancer would then move them apart again. A cluster placed from scratch
  now needs no move to be balanced.
- A `draining` assignment is reachable from `assigning` as well as `active`,
  since nothing reports `active` yet and the fence should not cost a move an
  extra generation. A drained shard still leaves only through a fresh
  `assigning`.
- A node marked draining no longer has its shards reassigned on the next
  placement pass to brokers that hold none of their log. Its shards are moved
  instead, which takes a few passes; the harness's `move_shard` steps
  placement until the move completes.
- `felix_router::shard` is no longer public. Everything in it was already
  re-exported at the crate root, so `felix_router::ShardRouter` and friends
  are the paths to use.
- `felix-common` drops what nothing used: `NodeConfig`, `LimitsConfig`,
  `Error::Config`, and every id type but `RegionId`.
- `felix-broker`'s `cache_watch`, `consumer_groups`, `dead_letters`,
  `durable`, `group_delivery` and `group_reader` modules are private. Their
  public types are at the crate root (`felix_broker::ConsumerGroups`,
  `felix_broker::GroupReader`, `felix_broker::DurableStorage`, ...), and the
  group tracker that `group_delivery` exposed is internal. `replication` and
  `timings` stay public modules. `ClaimedPublish` is now exported, since
  `Broker::claim_publish` returns it. The registry keys (`CacheKey`,
  `NamespaceKey`, `StreamKey`, `TopicKey`) are no longer public; nothing
  outside the broker used them.
- **The workspace is grouped by role.** Crates live under
  `crates/{protocol,server,sdk,testing}/` and the service packages are renamed
  `felix-broker-service` and `felix-controlplane-service` (binaries unchanged),
  so `cargo test -p broker` is now `cargo test -p felix-broker-service`. Crate
  internals are reorganised by domain; `CONTRIBUTING.md` has the rules.
- `felix-storage` paths: `CacheOp` is `felix_storage::cache::CacheOp`, `Epoch`
  is `felix_storage::log::Epoch`, the `Corruption*` types are only at the crate
  root, and the modules nothing outside the crate used (`commit_order`,
  `segment::io`, `disk_log::{epochs, recovery, retention, segments, sync}`) are
  private.
- `felix-controlplane-service` paths: the router and `AppState` are in `api`
  (was `app`), readiness is `api::readiness`, TLS is `server::tls`,
  `membership` and `placement` (with `ReplicaPositions`) are under `cluster`,
  the Raft store is `store::raft` with `command` and `state_machine` beneath it,
  metadata export is `store::export`, and `now_millis` is `clock::now_millis`.
  Two integration tests are renamed: `readiness_pg` is `pg_readiness` and
  `meta_raft` is `raft_state_machine`.
- `felix-broker-service` modules are grouped by job, so their paths changed:
  - `quic`/`transport::quic`, `auth` (with `auth_demo` as `auth::demo`) and
    `core_shards` are under `serving::`, as is forwarding to a shard's owner
    (`serving::forward`, from `peer::forward` and `peer::handler`).
  - `credential`, `membership`, `lease`, `node_catalog` and `client_endpoints`
    are under `cluster::`, and `controlplane` is `cluster::catalog_sync`.
  - `shard_watch`, `shard_lifecycle` and `shard_routing` are `shards::watch`,
    `shards::lifecycle` and `shards::routing`.
  - `peer::replica` is `replication::replica`, `peer::dispatch` is
    `node::peer_dispatch`, `durable_config` is `config::durable`, and `timings`
    is `observability::timings`. `peer` is now only the broker-to-broker
    transport.
  - Startup moved out of the binary into `node::run_with_shutdown`.
    `cache_routing` and `group_ops` are no longer public.
  - Log targets follow module paths, so a `RUST_LOG` filter such as
    `felix_broker_service::quic=debug` becomes
    `felix_broker_service::serving::quic=debug`.
- Only `felix-wire`, `felix-transport` and `felix-client` are published to
  crates.io. The server crates were only there because of the `in-process`
  feature below.
- **Breaking: Raft members need an explicit cluster id and never form an
  empty group by accident.** `FELIX_RAFT_CLUSTER_ID` is required and recorded
  in the data directory; a member refuses a store recorded under another id,
  and an existing data directory adopts the configured one.
  `FELIX_RAFT_INITIAL_CLUSTER_STATE` (`new` or `existing`, default
  `existing`): empty members form a group only under `new`, so a brand-new
  group needs `new` (the Helm chart's hook sets it). The chart's StatefulSet
  now creates members in parallel. (#727, #761)
- **Breaking: a durable shard with no caught-up replica waits for its owner.**
  A durable shard with no replicas, which is every `replication_factor: 1`
  stream, used to be placed on another broker about 15 s after its owner went
  quiet, where it served an empty log. Placement now holds it until the owner
  returns, which keeps its records at the same generation. It shows as
  `owner_unavailable` in `GET /v1/placement/plan` and in
  `felix_shards_unplaceable`; giving the records up is the new `abandon`
  step. In-memory shards still move at once. (#728)
- **Breaking: publishes are scheduled per shard and shared fairly across
  tenants.** The process-wide pool of four publish workers, hashed by stream,
  is replaced by one ordered lane per shard (or per remote shard being
  forwarded to), run on `FELIX_BROKER_PUB_WORKERS_PER_CONN` executors (default
  4) and picked by byte-weighted round robin across tenants, so a slow shard,
  a forward or a quorum wait no longer holds up other streams. Each tenant is
  guaranteed `FELIX_BROKER_PUB_QUEUE_DEPTH` slots (default 64) out of depth x
  workers and may borrow idle room. `FELIX_BROKER_PUB_FLUSH_CONCURRENCY` now
  counts per shard. A full queue answers an acked publish `overloaded` with
  reason `publish_queue_full`. Existing settings keep their names but change
  meaning, so revisit tuned values. New metric
  `felix_tenant_publish_queue_full_total`. (#774, #802)
- **Every write path checks the lease.** Forwarded publishes, cache puts and
  deletes, counter adds, group acks, nacks and dead-letter changes, and Kafka
  produce go through the same per-shard fence as a direct publish, which
  re-checks the lease when a queued write claims its offsets; a lapsed lease
  answers `shard_unavailable`/`fenced`. Once `majority_ack` is finalized,
  `Quorum` stream writes are acknowledged by their followers instead.
  (#738)
- **Replica reports get an answer per shard.** `POST
  /v1/nodes/{id}/replica-status` answers one outcome per shard (`accepted`,
  `stale`, `not_leader`, `unassigned`, `future_generation`) with 200 when all
  were accepted and 409 otherwise, where it used to answer 204. The control
  plane writes a report only if the node still leads the shard at that
  generation, checked in the same step, so a deposed leader's report is no
  longer stored. Old and new brokers and control planes interoperate. (#738,
  #757)
- **Readers of a `Quorum` shard see only committed records.** Subscriptions,
  replay, cache gets, counter gets, cache watches, group polls and Kafka
  `Fetch` on a replicated `Quorum` shard stop at the quorum mark, and Kafka
  reports the mark as the high watermark. Until `lease_free_reads` is
  finalized, a lapsed lease ends these readers with `shard_moved` and refuses
  cache reads as `shard_unavailable`/`fenced`. `Leader` streams are
  unchanged. (#738, #750)
- **Followers remember the newest leader they accepted.** Each shard
  directory holds a `replica` file with the highest accepted generation and
  the commit offset, synced before the first batch at a new generation, so a
  restarted follower still refuses an older leader. A `Quorum` leader sends
  its mark with each batch (peer kind 26), and a follower refuses a
  truncation below it. (#743)
- **Node expiry tolerates clock steps.** The control plane marks a silent
  broker down only after `FELIX_NODE_EXPIRY_TIMEOUT_MS` plus
  `FELIX_NODE_REGRANT_MARGIN_MS` (default a quarter of the timeout), measured
  on its own monotonic clock. A dead broker is placed elsewhere a little later
  than before. On Linux the broker times its lease on `CLOCK_BOOTTIME`, so a
  host suspended past the lease no longer wakes up holding it. (#743, #758)
- **Under Raft, heartbeats and the placement lease stay off the log.** The
  leader keeps them as soft state, answers a heartbeat only after a quorum
  confirms it still leads, and writes only expiries and a heartbeat checkpoint
  every 5 s. The placement lease now expires on Raft as on Postgres. (#745)
- **Raft upgrades no longer depend on rollout order.** Each member reports the
  metadata version it supports, and the leader proposes nothing above the
  group's minimum: new commands answer 409 until every member is upgraded, and
  new fields are either left out on every member or the command is refused. A
  member that receives an entry it would drop refuses it and counts it in
  `felix_meta_raft_unsupported_commands_total`, so a rolled-back member stops
  with an error instead of diverging. (#761, #857)
- **Faster shard move switch-over, broker side.** The broker long-polls
  `GET /v1/shard-assignments/changes` and acts on a change at once instead of
  on the next `FELIX_CONTROLPLANE_SYNC_INTERVAL_MS` tick, and a move's
  successor opens the shard ahead of the cut-over. On a local cluster the
  switch-over drops from about 8 s to under 100 ms. New metrics
  `felix_broker_shard_move_seconds` and
  `felix_broker_shard_switchover_seconds`. (#673)
- **Breaking: a prefix cache watch on a multi-shard cache must name its
  shard.** Without `shard` it read shard 0 and saw only the keys that hash
  there; it is now refused with the shard count. Open one watch per shard or
  use `ClusterClient::watch_cache_sharded`. (#647)
- **Each durable log flushes on its own thread** instead of tokio's shared
  blocking pool, where it queued behind other shards' work. The thread stops
  after 10 s idle. With `FELIX_STORAGE_IO_URING=1`, new work wakes the ring
  at once instead of waiting behind another log's fsync. (#692, #699, #716)
- **Cache and counter compaction runs in the background.** The write that
  crossed the threshold used to rewrite the whole live set under the shard
  lock (about 20 s with 20 MiB live). A write now only starts a pass, which
  copies live entries forward and deletes the sealed segments below the cut.
  `FELIX_STORAGE_COMPACTION_BYTES_PER_SEC` (default 64 MiB/s, `0` unlimited)
  paces it. (#789)
- **Opening a log no longer opens its sealed segments.** Recovery reads each
  sealed segment's header and last index entry only; files open on first read,
  with at most 256 open per log (`felix_storage_open_sealed_segments`).
  Retention no longer holds the segment lock while it unlinks. A broker also
  closes a shard's logs once it has no role in the shard, and opens shards in
  parallel. (#746, #765)
- **Breaking: connection-labelled subscriber metrics are gone.**
  `felix_sub_connection_subscribers` lost its `connection_id` label, and
  `felix_sub_conn_queue_len{connection_id}` is replaced by the histogram
  `felix_sub_conn_queue_depth`. The demo signing key is behind a new `demo`
  cargo feature, so `pubsub-demo-simple`, `cache-demo` and `latency-demo` need
  `--features demo`. (#747)
- **Breaking: unknown frame flag bits are refused on every stream.**
  `FrameHeader::decode` refuses any bit outside `KNOWN_FLAGS` with the new
  `felix_wire::Error::UnknownFlags`, which an exhaustive match must handle.
  (#737)
- **MTU overrides are clamped on Linux.** `FELIX_INITIAL_MTU` and
  `FELIX_MTU_UPPER_BOUND` above 6550 are lowered with a warning, so ten GSO
  segments fit one UDP datagram. (#737, #754)
- **A keep-alive that cannot keep the connection open is replaced.** A
  `FELIX_KEEPALIVE_MS` of zero, or not below half of
  `FELIX_MAX_IDLE_TIMEOUT_MS`, becomes a third of the idle timeout, with a
  warning. (#751)
- **A Raft write that cannot reach a quorum answers 503** instead of 500.
  The outcome is unknown, so a retried create may answer 409. (#813)
- **Group polls and in-memory group state are bounded.** One poll returns at
  most 1,000 records and about 4 MiB. A group untouched for 10 minutes (or
  twice its visibility timeout) is dropped from memory and rebuilt from disk.
  `FELIX_GROUP_MAX_IN_FLIGHT` (default 10000) caps a group's unsettled
  records; a poll at the cap returns empty, counted in
  `felix_group_polls_capped_total`. Long polls wake on appends instead of
  re-checking every 20 ms. (#731, #744)
- **`felix-loadgen` ingest stops at its deadline and spreads keys over every
  shard.** `--duration-secs` now bounds each send and ack wait, and the JSON
  report gains `completed_records`, `acked_records`, `acked_throughput_*` and
  `cut_off_records`. (#924)
- **npm publishes through trusted publishing instead of a token**, and each
  package is published with an explicit `npm publish`, platform packages
  first. A manual `npm_stage` input stages versions for a maintainer to
  promote. (#580, #581, #582)

### Removed

- **`felix-client`'s `in-process` feature and `InProcessClient`.** It wrapped
  an embedded `felix_broker::Broker` for two smoke tests and nothing else used
  it, but it made `felix-broker` and `felix-storage` optional dependencies of
  the client, and so forced them onto crates.io. Test against a broker over
  QUIC instead; `felix-cluster` starts one.
- **`Broker::in_flight_publishes`.** It counted claimed publishes for the
  drained report, which now reads the broker service's per-shard write fence
  instead.

### Fixed

- **In-memory replicated streams open after `generation_start` is finalized
  (#930).** A promoted shard of an in-memory stream tried to append a
  generation-start record, which only a durable log can take, so it never
  opened for writes and its promotion retried five times a second. In-memory
  streams now skip the record: their publishes take no log offsets and are not
  replicated, so there is nothing inherited for it to cover. A promoted shard
  kept closed after its fence now backs off, doubling from 200 ms to 2 s.
  
- **A cache put or delete ships without waiting for the replication tick
  (#928).** Stream publishes and counter updates woke the replication driver,
  but cache writes waited for its next tick (`controlplane_sync_interval_ms`,
  2 s by default), so a `Quorum` cache put took about 840 ms. Every cache write
  now starts a replication pass, for `Leader` caches too.

- **A broker's rotated refresh token is no longer world-readable (#913).** Each
  rotation wrote `FELIX_NODE_REFRESH_TOKEN_FILE` through a temporary created
  with the default mode, so 0644 under the usual umask, even when the operator
  had created the original 0600. The temporary is now created 0600, and a stale
  one left by a crash is removed first rather than reused with its old mode.

- **`FELIX_EVENT_BATCH_MAX_DELAY_US` bounds the whole batch (#719).** The
  subscriber feeder restarted the delay on every event, so a publisher sending
  faster than one event per delay held each subscriber's events until 64 had
  built up or 64 KiB filled: about 6 ms at one event per 190 µs. The delay now
  counts from the batch's first event, as documented.
- **An io_uring submit error no longer closes files under in-flight flushes
  (#722).** With `FELIX_STORAGE_IO_URING=1`, a failed submit dropped every
  outstanding flush's file while the kernel could still be syncing it, or
  had not yet taken its entry, so the sync could land on a reused
  descriptor. Each file is now held until its completion is reaped; the
  waiters are still failed with the error. `EAGAIN` and `EBUSY`, which only
  ask for completions to be reaped first, no longer fail any flush.
- **A power loss on a fresh node keeps its store roots (#888).** The stream,
  group, dead-letter, cache and counter roots were created without syncing the
  directory that holds them, so a power loss before anything else synced it
  could drop a root and the acknowledged records in it. Every new directory is
  now synced into its parent, and opening an existing root syncs it again.
- **A new copy of a trimmed shard is placed without a rebuild.** The leader's
  first batch opened an empty log at 0 on the new broker, which then refused
  the leader's bootstrap offer as if it held records. The copy waited for a
  rebuild slot, or for ever with `FELIX_REPLICATION_REBUILD_MAX_CONCURRENT=0`.
  An empty log now takes the offered base.
- **A subscription follows a moved shard off a draining entry broker.** A
  `ClusterClient` reader told `shard_moved` with no new owner named (a lapsed
  lease or a deposed leader ends readers that way) asked only its entry
  broker. When that was the old owner shutting down, it answered `draining`
  and then nothing, and the reader failed with "the new owner did not take it
  before the deadline". The follow now moves to another known broker when the
  entry broker answers `draining` or not at all, and a reconnect tries the
  broker it was using last. See `docs/multi-node-client.md`.
- **A broker handed a shard back after dropping held batches takes writes
  (#881).** Liveness only: no acknowledged write was lost. A lease-mode leader
  that lost its lease with `Quorum` batches still held dropped them, followed
  the new leader, and answered a batch shipped again with that batch's end.
  Its stream's commit order moved back below records already in its log, so
  once the shard moved back to it every publish timed out with
  `publish commit timeout`. The commit order now never moves backwards on a
  replicated batch. See `docs/replication-design.md`, "Replication".
- **A new leader names no follower short of the log it inherited (#882).**
  Until a majority held a record of the new generation, a leader measured its
  replica report against offset 0 and named every follower caught up,
  answered or not. In lease mode, where promotion trusts the report, two
  failovers in quick succession could promote a follower missing a record the
  first leader acknowledged. Stream shards promoted with the fence were
  covered by it; `Quorum` caches and unfenced stream promotions were not.
  The report, and a cache's counter level, now never name a follower short
  of where the leader's generation begins. Right after a failover, a new
  leader that dies before any follower has copied its inherited log leaves
  the shard unplaced until a broker holding that log returns. See
  `docs/replication-design.md`, "Who may be promoted".

- **A leader counts a follower only for what it has answered (#878).** The
  quorum mark and the replica report counted a follower the leader had not yet
  heard from at the offset its cursor starts at, one record below where the
  leader's own generation begins. A new leader, or a move's source, that could
  reach none of its followers then published a mark over records it inherited
  and no follower held: its commit offset covered them, and readers could be
  handed them as committed. Deposed, the broker refused to drop them and
  refused every rebuild, so it never rejoined. Both now count
  `FollowerCursor::confirmed`, what the follower answered holding at this
  generation. No acknowledged write was affected: a publish waiting on the
  mark is dropped when its generation ends. See `docs/replication-design.md`,
  "Replica reports and the committed mark".

- **A `Quorum` failover no longer promotes a move's destination.** Its broker
  opened the shard as the move's cut-over, without the promotion fence, and
  under `majority_ack` the report that named it caught up could predate a
  record the old leader acknowledged on its followers, so that record was
  lost. Failover on a durable `Quorum` stream now ends the move instead. A
  promoted leader that gets a new generation while still fencing also keeps
  replication paused until it reopens, rather than shipping its unfenced log
  at the old generation in between.
- **A cache leader that loses its leadership rejoins as a follower (#863).**
  Cache leaders now record where their generation began, on the cache and
  counter logs, and accept the generation on both. Before, a cache leader that
  died holding a record no majority had came back with no generation history,
  halted on that record, and refused the new leader's rebuild for the rest of
  the generation, so a later drain could wait out the 30-minute move timeout.
  A rebuild now keeps the follower's records below its commit offset and drops
  only what lies past them; the leader re-ships from its base, so those records
  are compared as they arrive, and a committed record that disagrees halts
  loudly (`below_commit`) and refuses further rebuilds from that leader. A
  refused rebuild is asked again after a backoff (5 s, doubling, capped at
  5 min) instead of never. `FollowerCursor::rebuild_refused` is now an
  `Option<RebuildBackoff>`. See `docs/replication-design.md`, "Rebuilding a
  halted follower".

- **A `Quorum` failover keeps its replica set.** Failover used to rebuild the
  followers from live brokers, dropping the dead leader and adding a broker
  that had never held the shard. With `majority_ack` finalized the promoted
  leader fences a majority of that new set, which it could make with the
  newcomer alone, or with nobody when no other broker was live, and so open
  without a write the old leader and another follower acknowledged. A
  durable `Quorum` stream now keeps the previous set, the dead leader in it,
  so the fence needs a majority of the set that acknowledged. The dead
  member stays a follower until it returns or is drained. Upgrade the
  control plane before finalizing `majority_ack`.
- **Replacing a `Quorum` follower keeps what the old set acknowledged.** A
  drain seats the replacement and drops the old follower once the
  replacement is within the move lag bound, or once a report names it caught
  up, which a leader does for every follower at a new generation before
  anything is counted there. Seated early, the replacement and a lagging
  follower were a majority of the new set without a record the leader and
  the old follower acknowledged, and a failover then lost it. On a durable
  `Quorum` stream the seat now also waits until the replacement holds what a
  majority of the set holds.

- **A subscription's `live_offset` is reachable after a leadership change.**
  It was the raw log tail, so when the log ended in a new leader's
  generation-start record, which is never delivered, a reader waiting to reach
  `live_offset` waited until the next client write. It now stops short of
  trailing generation-start records, never below `start_offset`.
- **A cache write the store refused is no longer acknowledged.** A put or
  delete whose log write failed (a failed fsync poisons the shard) was
  logged and answered as a success, so a `Quorum` cache could acknowledge
  writes that later reads did not return. It is now a storage error, and a
  failed read is an error rather than a miss. `felix_storage::StorageApi`'s
  `put`, `get` and `delete` return `Result`.
- **A Raft leader elected after a clock step back expires a dead broker in
  one window.** The leader judged a broker it had not heard from by the
  log's stamp when that was later than its own start, so a stamp left in the
  future by a step back, or by an old leader whose clock ran ahead, kept a
  dead broker placeable until real time caught up. It now ages every broker
  on its monotonic clock only, from its election or the broker's
  registration, and lists a stamp ahead of its clock as now. Separately, a
  leader that died was counted at metadata level 0 by its successor, which
  then fell back to heartbeats and expiry through the log for as long as the
  old leader stayed down. The member probing a peer's level now states its
  own, so every member knows the leader's.
- **A record a new leader inherited is no longer lost after it was
  acknowledged** (Raft's Figure 8), once an operator finalizes the new fleet
  feature `generation_start`. A leader then appends a generation-start record
  whenever it starts leading a stream shard (after a promotion's fence, at
  either end of a move, on a cancelled move's hand-back) and its quorum mark
  counts a majority only once it reaches a record of the leader's own
  generation, so an inherited record is acknowledged only when a later fence
  cannot prefer a log without it. Acknowledged inherited records are readable
  at the new leader without waiting for a client write. Until the finalize,
  brokers count as before. Readers skip the record's offset; see
  `docs/protocol.md` for how a subscriber tells it from a drop. Finalize it
  only once every broker runs this version; it is one-way (see the upgrades
  page).
- **Opening a `ClusterClient` subscription waits out a shard that is still
  opening.** `subscribe`, `subscribe_from` and `subscribe_sharded` failed at
  once on `shard_unavailable`/`not_ready`, which a leader answers while it
  fences its replicas after a promotion, including at cluster start. They now
  retry `retry`-class refusals with the `ReconnectPolicy` attempts and
  backoff, as a publish does; a `fatal` refusal still returns at once.
- **A cache or counter shard that an older build left mid-compaction opens
  whole again.** In 0.5.0 and earlier, compaction swapped a shard directory
  with `<shard>.retired` and `<shard>.compacting` siblings. Background
  compaction dropped that swap and its recovery, so on upgrade a shard
  stopped between the two renames opened empty. Opening a shard now settles
  the old swap first: it restores `<shard>.retired` when the shard directory
  is missing, and it deletes leftover siblings when the directory is there.
  The cleanup assumes that a shard directory next to `<shard>.retired` is
  complete, and deletes `.retired`. That holds for every release. It fails
  only for someone who ran an unreleased main build from between #789 and
  #797 on a half-swapped shard: that build opened the missing directory as a
  new, empty shard, and `.retired` held the only copy of the data. If you did,
  replace the shard directory with its `.retired` sibling by hand before
  starting this build.

- **A power loss during a replication truncation or reset no longer leaves a
  log that refuses to open.** Truncation unlinked the segments past the cut
  (sealed ones newest first, the active one last) and synced the directory once
  at the end. A reset created its new segment before deleting the old ones.
  So a power loss could leave segments that do not meet, and recovery
  reported corruption. Both now delete newest first with a directory sync
  after each unlink, and a reset creates its new segment only after the old
  ones are gone. An interrupted pass leaves a longer log, which replication
  cuts again. A head gap that an older build's retention left behind still
  needs a manual fix; see "A gap at the head left by an older build" in
  `docs/durable-storage.md`.

- **A power loss during a retention sweep no longer leaves a log that refuses
  to open.** Retention unlinked a sweep's segments without syncing the
  directory, so the device could keep a newer unlink and lose an older one.
  Recovery then found an offset gap and reported corruption. Segments are now
  unlinked oldest first with a directory sync after each, so an interrupted
  sweep leaves a longer log instead.

- **A `ClusterSubscription` read cancelled mid-resume no longer ends the
  subscription.** After a lost connection, `next_event` cleared the loss
  before resubscribing, so a caller that dropped the call partway (a read
  under `tokio::time::timeout`, and every Python `next_event(timeout=...)`)
  came back to the dead subscription and got `None`, as if the broker had
  closed the stream. The loss is now kept until the resubscribe lands, and the
  resubscribe (after a loss or a shard move) runs on a task of its own, so a
  caller polling with a timeout shorter than a reconnect no longer restarts it
  on every call and never finishes.
- **Python's `closed` tells a timeout from the end of the stream.** It was
  only set by `close()`, so after `next_event(timeout=...)` returned `None`
  there was no way to tell the two apart, which its documentation said there
  was. It is now also set once the broker ends the stream.
- **A publish in flight when its shard's log is reset no longer reaches
  readers.** A publish waiting behind earlier ones when the broker became a
  follower (or its log was rebuilt) was woken by the reset and went on to put
  its offsets from the old log into the cleared replay ring and fan them out.
  It now fails with `unacknowledged` and applies nothing.
- **Acks for group claims made before a failover, move or eviction are
  settled.** A new owner refused acks and nacks for records an earlier owner
  had handed out, as `invalid_request`, which is fatal. It now accepts any ack
  below the log tail it inherited. An ack for a record written after that and
  not yet polled is refused with the new `stale_claim` code (retry class
  `retry`; an older client sees an unknown code with that class). An offset
  past the log tail is still `invalid_request`. (#760, #776)
- **A traced publish no longer panics a stream handler.** The binary batch,
  JSON publish, JSON batch and subscribe handlers held a span guard across an
  `.await`. When the task resumed on another worker the guard exited there,
  leaving a stale span on the first worker's stack; the next span created on
  that worker could then clone the closed span and panic with "tried to clone
  a span that already closed", killing the publish stream. The binary batch
  span is `info`, so this hit the default filter under load, and a slow
  `on_close` in the OpenTelemetry layer widened the window. The handlers now
  use `.instrument(span)`, and `clippy.toml` rejects span guards held across
  an await.

- **`felix_publish_requests_total` and `felix_publish_bytes_total` are recorded
  in a default build.** Both went through the `telemetry`-gated macros, so a
  broker built without that feature exported neither while serving traffic.
  Bytes are now counted for fire-and-forget (`accepted`) publishes too, as the
  payload sum of the request, and no longer for a batch whose acknowledgement
  timed out. The observability page marks which of the listed metrics still
  need the `telemetry` feature.

- **A `Periodic` fsync tick skips a log with nothing to flush.** Every open
  log fsynced on every tick, written or not: a broker with ~200 idle shard,
  cache and counter logs issued ~800 fsyncs/s.

- **Clients publishing one stream spread across a broker's listeners.** The
  stream-to-publish-stream hash used a seed fixed for the whole process, so
  every `Client` in a process sent a given stream down the same pool slot, and
  so to the same listener. On a four-listener broker fed by four load
  generators, two ports carried all the publish data (3.1 GB and 9.4 GB) and
  the other two only handshakes. The seed is now per client; one client still
  keeps each stream on one writer.

- **Concurrent "ensure signing keys" calls agree on one key set.** Postgres
  and in-memory control-plane stores checked for a tenant's keys and wrote new
  ones in separate steps, so racing callers each generated keys and all but
  the last returned a set that was then overwritten; tokens signed with it
  would not verify. Postgres now decides under the tenant row lock, the way
  auth bootstrap does, and the in-memory store under one write lock. The Raft
  store was already safe: install-if-absent is applied through the log.

- **A failover no longer costs a publisher 30 seconds.** A publish in flight to
  a leader that was killed waited out the 30 s ack timeout, because a killed
  broker sends no QUIC close and the connection only died at the 30 s idle
  timeout. The default QUIC idle timeout is now 6 s and keep-alives go every
  2 s (`FELIX_MAX_IDLE_TIMEOUT_MS`, `FELIX_KEEPALIVE_MS`), so the dead
  connection fails the waiting publish and `ClusterClient` retries on the new
  leader in about 6 s. Quiet connections stay open on the keep-alives. A
  keep-alive not below half the idle timeout is replaced (see Changed).

- **A publish to a shard that cannot be served is no longer called "stream not
  found".** The broker kept the right code but replaced the message with
  `stream not found: ...` for every refused publish, so a shard that was
  moving, fenced or still opening read as a missing stream to operators and to
  clients without error codes. Only a stream that does not resolve says that
  now; any other refusal keeps its own code and text, e.g. `publish to
  t1/ns/orders refused: this broker is still opening the shard`. Clients that
  matched on the old text for these cases will see the new one; retry
  behaviour of coded clients is unchanged, since the code was always
  `shard_unavailable`.

- **Binary publish acks carry the error's detail.** A failed binary ack had the
  code but dropped `detail`, so a binary publisher never learnt a
  `shard_unavailable` reason or a `moving` shard's suggested wait. The new flag
  bit `FLAG_BINARY_PUBLISH_ACK_DETAIL` (`0x0400`), negotiated like
  `FLAG_BINARY_PUBLISH_ACK_CODE`, adds it after the code; `felix-client`
  offers it and fills `BrokerError::detail` from it. The new
  `encode_publish_ack_bytes_detailed` encodes it; `PublishAck` gains a
  `detail` field.

- **Forged upstream tokens can no longer make the control plane hammer an
  IdP.** A token with an allowlisted issuer and an unknown `kid` made
  `/token/exchange` re-fetch that issuer's JWKS before any signature check, one
  fetch per request, with no credential needed. Each JWKS URL is now fetched at
  most once per 30 seconds, concurrent misses share the fetch in progress, and
  JWKS and discovery requests time out after 10 seconds. A key the IdP rotates
  in is accepted within 30 seconds of its first use.
- **An assignment change refreshes the node catalog.** A broker read
  `/v1/nodes` on a wake only when an assignment named a node it did not
  know. A broker that restarted comes back under the same id on new ports,
  so it was known and its old address kept: the first ship or forward to it
  after a move waited for the next catalog tick
  (`FELIX_CONTROLPLANE_SYNC_INTERVAL_MS`). Every wake now reads the
  catalog, alongside reconcile rather than before it, and each read is
  bounded at 5 s so a control plane that never answers cannot hold the feed
  (`a_wake_refreshes_the_address_of_a_node_that_moved`, and in
  `felix-cluster`, `a_move_onto_a_restarted_broker_does_not_wait_for_the_catalog_tick`).
- **A leader ships to a restarted follower at its new address.** A
  follower's cursor kept the address it was created with for the whole
  generation, so a broker that restarted on new ports, still in the
  replica set, was dialled at its old one until the shard's generation
  changed. A move staged onto a broker that had just restarted never
  caught up and sat at `staged` until the move timeout. The cursor now
  takes each pass's address from the route, so the follower is reached
  within one catalog refresh (`FELIX_CONTROLPLANE_SYNC_INTERVAL_MS`)
  (`a_follower_that_moved_address_is_shipped_to_at_the_new_one`, and in
  `felix-cluster`, `a_restarted_broker_takes_shards_again`).

- **A broker that took a shard over replays all of it.** A follower's
  replay ring was filled when the first replicated batch opened the stream
  and was never touched again, so after a failover or a planned move a
  reader from the start got that first batch and then the live edge,
  skipping everything replicated in between. The records were on disk; a
  cursor-based subscribe had the same hole. The ring is now emptied as
  replicated records move the tail, and a reader is served from the log
  (`records_replicated_after_the_first_batch_replay_from_the_start`, and
  in `felix-cluster`, `a_handoff_that_times_out_loses_no_acknowledged_record`).
- **Client: out-of-order publish acks no longer break the stream.** The
  broker answers acked publishes as each completes, so on a publish stream
  carrying several at once a `Quorum` or forwarded publish can be answered
  after one sent behind it. The client required acks in request order and
  treated any other as a protocol error, failing every publish outstanding
  on that stream and reconnecting. Each answer now goes to the request it
  names (`acks_answered_out_of_order_reach_their_own_requests`).

- **A Postgres-backed control plane keeps a stream's replication factor.**
  Reading a stream back always reported a replication factor of 1, so a
  replicated stream was placed as leader-only, and any patch to the stream
  (retention, consistency, delivery) wrote the 1 back over the stored value.
  The store's Postgres tests, which would have caught it, never ran: `task
  test` did not enable their feature, and when enabled they skipped
  themselves, because resetting the schema failed on a foreign key and the
  tests sharing it deadlocked. They now run with the database `task test`
  starts, serially, and a setup failure fails them.
- **A `Quorum` shard is replaced when its leader dies mid-publish.** A leader
  reported a follower caught up only when it held the leader's whole log, so a
  publish landing between shipping and the report left every follower one
  record short and the report named nobody. A leader killed right then left
  the control plane no replica it may promote, and the shard stayed down for
  good while its producers were told `stream not found`. Under `Quorum` a
  follower now counts as caught up when it holds everything up to the offset a
  majority holds, which is every record that can have been acknowledged.
  `Leader` streams and moves still require an exact copy.

- **The move limits hold across control-plane instances.** Each placement
  write was conditional only on its own shard's generation, so two
  Postgres-backed instances, or a pass and an operator's request on another
  instance, could each read the last free slot and start moves on two
  different shards. One instance now runs the timed placement passes, the
  holder of a lease in the store that lasts three reconcile intervals, is
  renewed every pass and is released on shutdown; under Raft the leader
  holds it. Every placement write, operator steps included, is also fenced
  by a placement token read before the pass or request decided: a write
  lands only if no other placement write landed since, and a new holder
  advances the token, so an instance that paused past its lease writes
  nothing after a takeover. Passes woken by a report still run where the
  report arrived. Postgres gains migration `0016_placement_lease.sql`; the
  Raft log gains `put_shard_assignment_fenced` and `take_placement_lease`
  commands, which a follower running an older build refuses, so upgrade
  every member before the leader. `ControlPlaneStore::put_shard_assignment_if`
  takes the token. Metrics: `felix_placement_lease_held`,
  `felix_placement_lease_takeovers_total`,
  `felix_placement_writes_fenced_total`.

- **A redirect to a draining broker carries its address.** A `not_leader`
  answer or publish-ack owner hint naming a broker that is being drained, but
  still leads the shard, omitted the client address because only brokers
  eligible for new work were listed. Routable brokers' addresses are now used
  for redirects; `topology` still lists only eligible brokers.
- **One refused publish failed later publishes on the same connection.** A
  publish the broker refused (an unknown stream, a forbidden one, overload)
  stopped the client's publish worker that sent it, and every later publish
  routed to that worker, to any stream, got the same refusal back without a
  code. `ClusterClient` then took the uncoded error for a dead connection and
  reconnected. A refusal now answers only the publish it belongs to; a broken
  or timed-out ack stream still ends the worker.

- **A long replay lost records and could look stalled.** A subscription
  resumed from an early offset dropped history even when the application read
  every event promptly: the broker writes history as fast as it reads it, and
  the client drained it into its bounded queues under the default `drop_new`
  policy. A replay of 5,000 records typically delivered the first 256 and a
  scattered few after; when the tail was among the drops, the subscription
  went quiet until the next live publish. History below the subscription's
  `live_offset` now waits for room in the client's queues whatever the policy,
  so a replay is paced by its reader and never dropped. Live records past
  `live_offset` keep the configured policy.

- **A subscription's last events could be dropped when it ended.** The
  subscriber's connection writer dropped deliveries queued in the same batch
  as its unregister, and the feeder forgot the subscriber's connection before
  deliveries still in its lane queue were routed. Both now deliver them first,
  so a subscriber ended by a shard move receives everything the broker
  committed.

- **A `Leader` publish acknowledged on enqueue could be dropped without a
  trace.** With `ack_on_commit` off (the default) the ack goes out when the
  publish is queued; if the broker's lease lapsed before the worker wrote it,
  the worker refused the write and the refusal went nowhere. The refusal is
  right (another broker may lead the shard), so admission now reads the lease
  clock for such a publish and, with less left than the publish queue wait plus
  the ack wait (capped at half the lease), waits for the write, so a lapse
  reaches the client as `shard_unavailable`. A pause that starts after the ack
  can still strand one; it is counted in the new
  `felix_broker_acked_publishes_dropped_total{reason}` and logged at warn. The
  docs no longer claim a `Leader` ack means the record is durable under the
  default. (#671)

- A `Quorum` stream placed with one replica refused every publish on a
  cluster with `leadership_lost`: nothing ships for such a shard, so no quorum
  mark was ever published. The leader alone is its majority now.

- **An acknowledged write could be lost in a planned shard move.** Admission
  checked that the broker served the shard, but an admitted publish could wait
  in the publish queue and claim its offsets after the old leader had reported
  `drained` and the control plane had cut over; it was then committed and
  acknowledged on a broker the new owner never copied it from. The drained
  report guessed at this with the tail holding still for two passes, which a
  deep enough queue outlasts. The same gap existed for cache puts and deletes,
  counter adds, consumer-group polls, acks, nacks and dead-letter changes, and
  publishes forwarded to the old leader.

  Every such write now enters a per-shard write fence right before it claims
  its place in the log and holds it until it is durable and fanned out. The
  shard lifecycle closes the fence as soon as it sees a move, and a write that
  reaches the fence afterwards is refused the way a write to a shard the broker
  does not serve is. The drained report goes out only once the fence is closed
  with nothing inside it, which makes it exact. The readers a moved shard's old
  leader ends now receive every record it committed first. The TLA+ model splits
  admission from the claim, and `FelixShardHandoffNoClaimFence.cfg` shows the
  loss without the check.
- **A planned shard move could lose a dead letter or a counter add.** The old
  leader reported `drained` on the shard's own log and shipped its consumer
  groups' cursors and dead letters, and its cache's counters, only afterwards,
  logging a failure and moving on. A dead letter the new owner lacked was a
  record its group silently skipped, and a counter add it lacked was an
  acknowledged add gone from the sum. The drained pass now ships those logs
  first and reports `drained` only once the move's successor holds them; any
  other replica still missing them is left out of the report's caught-up
  list rather than holding the move. A move that lost its successor waits for
  every replica level on the shard's log. A move held on them stays
  `Draining`, and `felix_broker_replication_drain_withheld_total{log}` and a
  warning naming the shard and follower say why. Brokers now read the
  assignment's `successor`.

- A broker shutting down in the middle of a credential refresh could exit after
  the control plane had rotated its refresh token but before writing the
  replacement, so the next start presented a spent token and the chain was
  revoked. Shutdown now waits, within the drain deadline, for a refresh in
  flight to finish.
- **A failed fsync poisons the log.** Linux can drop the dirty pages behind a
  failed fsync, so a later successful sync could acknowledge lost data. Any
  flush, seal, truncate or reset failure, including a failed directory or
  epoch-file sync, now stops the log's durable offset, and every later write
  returns the error until the broker restarts. Readers of a poisoned `Leader`
  stream stop at the durable offset. (#726, #777, #851)
- **Recovery repairs what a power loss leaves.** A zero-filled tail is cut
  back as a torn tail; a roll interrupted by power loss, a segment cut short
  while it was sealed, and an empty segment left by a lost background roll are
  repaired; a sealed segment whose index points at the wrong place is
  rescanned. Each log keeps a `durable.mark` file, and damage past it is
  repaired as a torn tail, so a power loss under `Periodic` or `None` fsync no
  longer leaves a shard that refuses to start. Damage before the mark is still
  fatal. (#726, #746, #754, #759, #775)
- **A cancelled cache put or delete is still applied.** A write cancelled
  after it claimed its offset released its commit turn before its fsync
  finished, so readers could see a record that was not yet durable. (#726)
- **A follower's commit offset is on disk before it acknowledges, under
  `OnCommit`.** It was written at most once a second, so a crashed follower
  could read back a lower offset and allow a deeper truncation. (#769)
- **A panicking publish worker is restarted**, and only the job it was
  running fails (`felix_broker_publish_worker_restarts_total`). Graceful
  shutdown now waits for queued publishes, including ones acknowledged on
  enqueue, to be written. (#747)
- **One stalled subscription no longer blocks the others on its
  connection.** Each subscriber has its own queue in the connection writer
  and drops only its own frames (`felix_sub_queue_dropped_total`). A `Latest`
  subscriber no longer gets live records from below its start offset. (#747)
- **An idempotent producer no longer reuses a sequence after an ambiguous
  failure.** The next, different batch went out under the same sequence and
  was answered as a duplicate without being written. Such a batch is now held
  in doubt: only the same payloads may be re-sent under it. (#737)
- **A lost connection ends a subscription with an error, not as the end of
  the stream.** It surfaces as `felix_client::SubscriptionLost`, and
  `ClusterSubscription` resubscribes from the next offset until the retry
  policy's deadline. A publish larger than the 4 MiB in-flight budget now goes
  out alone instead of never. (#737)
- **A redrive survives a failover.** It is one durable write, so a new leader
  delivers redriven entries again, and a failed dead-letter write is retried
  on the next poll instead of stalling the group. (#731)
- **A consumer group cannot redeliver acked records after its shard moves
  back.** The in-flight tracker now resets when a broker starts a new term
  leading the shard. (#688)
- **A follower's leftover tail from an older leader is compared before a new
  leader ships past it**, so a dead leader's unacknowledged write cannot
  survive at an offset the new leader filled differently. A dropped suffix is
  dropped from the replay ring too. (#779, #782)
- **A follower keeps the generation each record was written at.** It labelled
  every record with the sender's generation, so a copy of an inherited record
  looked newer and a later promotion could prefer that log and lose an
  acknowledged record. Batches now carry per-record generations (peer kinds 32
  and 33, capability `GENERATION_LABELS`); the fix holds once every broker
  runs this version. (#814, #837)
- **A `Quorum` publish no longer fails while a move is staged.** It waits for
  the new generation's first quorum mark instead of being refused. (#796)
- **A slow peer no longer holds other quorum marks.** One unresponsive peer
  could delay every `Quorum` acknowledgement on the broker by about 2 s; each
  shard now replicates on its own schedule. (#804)
- **One slow peer request no longer stalls every peer.** Broker-to-broker
  handlers ran inline on the QUIC I/O thread. (#767)
- **Brokers rejoin after being marked down, and a control-plane outage no
  longer expires the fleet.** The expiry sweep waits a full window after
  start, an election or a lost store, and broker calls to the control plane
  have deadlines. (#730)
- **Deregistering a live broker no longer allows two leaders.** A `left` node
  is treated as draining until one expiry window plus the regrant margin has
  passed since its last heartbeat. (#766)
- **A dead broker expires in one window after the control plane's clock steps
  back** on the memory and Postgres stores. (#785)
- **Replica reports survive a Raft snapshot** and the `migrate` export.
  (#849)
- **A retried Raft write no longer answers 409 for its own success.** Each
  write carries a request id fixed before the first attempt. (#602)
- **A Raft member that lost its volume does not vote until it has caught
  up**, so it cannot win an election and truncate acknowledged metadata
  writes. (#670)
- **A control-plane member that cannot verify a token says so** with `503
  cannot_verify` instead of `401 invalid token`. (#603)
- **Two control-plane instances could undo each other's shard moves.** Each
  instance wrote what it planned unconditionally, so one that stalled could
  hand a shard back to its old leader after another had cut over. Every
  placement, promotion and move step is now written only if the shard is still
  at the generation it was planned from
  (`ControlPlaneStore::put_shard_assignment_if`, Raft command
  `PutShardAssignmentIf`); a skipped write is counted in
  `felix_shard_assignment_write_conflicts_total` and re-planned. (#660)
- **The docs said the clients were not installable.** `felix-client` is on
  crates.io, PyPI and npm; the client pages and binding READMEs now say how to
  install it. (#585)
- **Release pipeline fixes.** The npm job published nothing and reported
  success; it now moves each binary into its platform package, publishes the
  main package last, and checks the registry. The Node addon's
  `x86_64-apple-darwin` leg uses the pinned toolchain. The PyPI step skips
  files already uploaded, the crates.io job waits out the new-crate rate
  limit, and every npm command pins the public registry.
  `scripts/npm_first_publish.sh` claims a new package name, which CI cannot.
  (#578, #579, #580, #582, #583, #584)

### Known limitations

Deliberately not in this preview:

- A single acked publish on the fsync path still takes longer to be
  acknowledged than the comparable NATS JetStream setup (#926).
- Claiming a lane's queued publishes as one durable append is still being
  measured (#932).
- A publish connection's QUIC receive windows can buffer far more than the
  ingress budget before backpressure applies (#923).
- `Quorum` cache and counter shards still open on the lease, not on a fenced
  majority (#933).

## [0.5.0] - 2026-09-19

A third client, and the release where the data path stopped paying for
compatibility.

**A Node.js / TypeScript client**, a napi-rs addon over the same Rust client
the Python binding wraps, passing every required scenario in the conformance
catalogue with CI and the release pipeline both gated on it.

**The data path is binary.** A routing key now rides in the binary publish
frame, so a keyed publish no longer falls back to JSON (which measured 645.8
MB/s against 917 for the same workload), and the JSON publish surface is deprecated
for removal in 0.6.0. A forwarded publish now says so on its ack and names the
shard's owner, which makes the cost of publishing to the wrong broker visible
for the first time.

**Two defaults changed on measurement.** MTU discovery is bounded below Linux's
UDP GSO ceiling, where the old bound could stall delivery outright on a
jumbo-frame network; and a broker joining a cluster refuses to start with a
credential nothing can renew, instead of running fine until the token expires
and the lease lapses under it.

**Upgrade notes.** A deployment passing an expiring `FELIX_NODE_TOKEN` by value
must now set `FELIX_NODE_REFRESH_TOKEN_FILE` or `FELIX_NODE_TOKEN_FILE`. Two
docs URLs moved, listed below.

**Wire protocol:** two new frame flags, `FLAG_BINARY_PUBLISH_KEYED` (`0x0040`)
and `FLAG_BINARY_PUBLISH_ACK_OWNER` (`0x0080`). `VERSION` remains `1`,
`INTERNAL_VERSION` remains `1`, and no feature bit is added. Both are negotiated
on the handshake, so a client and broker that disagree about either exchange the
same bytes they did before.

### Added

- **A forwarded publish says so on its ack, and names the shard's owner**
  (#536). A publish for a shard the receiving broker does not own is forwarded
  to the owner and acknowledged once the owner has written it. That is correct,
  but it was invisible, so a client kept publishing to the same entry broker
  forever while every record was decrypted, re-encrypted and decrypted again on
  the way. A perf session put the cost at roughly half the throughput per core:
  **~250 MB/s per busy vCPU direct against ~140 forwarded**.

  `FLAG_BINARY_PUBLISH_ACK_OWNER` (`0x0080`) is a modifier on the publish ack,
  the shape `FLAG_BINARY_PUBLISH_KEYED` established. The bit's presence is the
  signal that forwarding happened; the payload carries the owner's `node_id`,
  the address it serves *clients* on, and the ownership generation.

  It is only a hint. The publish already succeeded, so a client that ignores
  it is exactly as correct as before, and just as slow. That makes it safe to
  add, since nothing depends on a client acting on it. It is only set for a
  client that advertised the bit, and an ack with no owner is byte-identical to one
  from before the bit existed.

  Clients count it as `felix_client_publish_forwarded_total`, labelled by owner,
  and `felix_client::publishes_forwarded()` exposes the same number without the
  telemetry feature, so a build compiled without measurement can still tell
  whether it is paying for forwarding.

  **Routing on the hint is not built yet.** Caching shard → owner and sending
  the next batch straight there needs a connection per owner and a client-side
  `shard_for(key)`, neither of which exists. That is a separate change, and
  this one makes its benefit measurable.


- **A routing key rides in the binary publish frame** (#549). A keyed publish
  used to force the JSON encoding, because the binary layouts were fixed and had
  nowhere to put a key. That fallback measured **645.8 MB/s against 917
  MB/s** unkeyed on the same rig, with user CPU up from 20% to 28%. Routing a
  record cost roughly 30% of throughput, so sharding carried a real cost.

  `0x0040` is a modifier on `0x0001`, the shape `FLAG_BINARY_PUBLISH_ACKED`
  already established: the body is prefixed with a `u16` key length and the key
  bytes. With both bits set the correlation prefix still comes first, so a
  broker reads `request_id` at offset 0 whether or not a key follows.

  A broker that predates the bit would read `key_len` as `tenant_len`, so the
  client sends the keyed binary frame only to a broker that advertised it and
  uses JSON otherwise. The fallback costs throughput and never correctness.

- **A Node.js / TypeScript client** (`crates/felix-typescript`), a napi-rs
  addon over `felix-client` instead of a reimplementation of the protocol.
  The reasoning matches the Python binding, and so does the surface: publish
  (keyed, or at-least-once), subscribe, sharded subscribe with per-shard
  resume, cache get/put/delete, counters, cache watches and consumer groups.
  Every call returns a `Promise`, and every handle is disposable.
  Errors arrive as typed classes (`ConnectionError`, `AuthError`,
  `NotFoundError`, `CursorError`, `InvalidArgumentError`) that mirror the
  Python binding's exceptions, so an application branches on the error class
  instead of the message text.

  It passes the client conformance suite, and CI and the release pipeline are
  both gated on that: the suite drives a real three-node fixture cluster,
  names the catalogue scenario each test demonstrates, and
  `felix-conformance verify` checks the results against the catalogue, so a
  green run that quietly skipped a required scenario still fails. Not
  published to npm: the addon is built per platform and attached to the GitHub
  release, with the npm step behind `PUBLISH_NPM` for the same reason PyPI is
  behind `PUBLISH_PYPI`.

- **`task release:check`**, and the release refuses a tag that disagrees with
  the tree. A tag and a version that disagree ship artifacts labelled with
  neither, and nothing else notices: the archive is named from the tag, each
  crate is built from its own manifest, and both succeed. The wheel, the npm
  package and the Helm chart each carry a version of their own, so bumping the
  workspace was never enough. CI asserts the fields agree with each other, which
  is the half a pull request can be wrong about; the release job additionally
  asserts they match the tag, before anything is published.

- **`task lock:refresh`**, and CI fails when a build updates a lockfile the
  commit did not include. Six crates declare their own `[workspace]` (the four
  under `demos/`, plus the Python and TypeScript bindings), so the repository
  workspace never touches their `Cargo.lock`. All four demo locks had sat at
  `0.4.0-preview` through two releases and had never heard of `io-uring`,
  because CI regenerated them on every run and nothing looked at what changed.

- **`felix-loadgen --keys <n>`** spreads the ingest scenario's batches over `n`
  routing keys. The scenario published unkeyed, and an unkeyed record resolves
  to shard 0, so every "multi-shard" measurement taken with it was really a
  single-shard one. A 12-shard and a 1-shard stream measured identically
  (920 vs 923 MB/s) because both exercised the same log. Default `0` keeps the
  old behaviour, so existing runs stay comparable.


- **A crates.io publish job** (#574), behind `PUBLISH_CRATES` like the PyPI and
  npm ones. The Rust client is what the other two bindings wrap, and it was the
  one registry with no job at all.

  The order is the mechanism: crates.io resolves each dependency against the
  registry as the crate uploads, so a crate published ahead of something it
  depends on fails *halfway*, with the earlier crates already permanent. The
  job walks a topological sort of the workspace's internal edges and skips any
  version already on the registry, so a re-run after a partial failure
  completes rather than erroring on what already landed. `task publish:check`
  asserts that list is every publishable crate and is really topological,
  because nothing about adding a crate to the workspace forces anyone to
  revisit a workflow file.

  `felix-broker` and `felix-storage` are published too, AGPL-3.0 and all:
  `felix-client`'s `in-process` feature declares them optional, and crates.io
  resolves an optional dependency like any other: `cargo publish --dry-run`
  refuses `felix-client` without them. The licence split is unchanged; a
  default `felix-client` build still pulls no AGPL-3.0 code.


- **The npm publish can run** (#575). napi ships one package per
  platform (the main package declares them as optional dependencies and npm
  installs the matching one), and none of that existed: no `npm/` directory, no
  `optionalDependencies`, and a loader that only looked for a file beside
  itself. `napi prepublish` had nothing to publish.

  Five platform packages now cover exactly the five targets the release builds,
  and the loader resolves the installed one, detecting musl rather than
  assuming glibc. A checkout is unaffected: a local build still wins, which is
  what the conformance suite runs against. `check_npm_packages.py` ties the
  build matrix, the declared triples and the packages on disk together, because
  drift between them publishes cleanly and fails at `npm install` on someone
  else's machine, against a version that is permanent. The napi CLI is pinned
  to `@2`, matching the napi crate, whose v3 renamed the config keys this
  package uses.

  Registry metadata went with it: neither binding shipped a `LICENSE` despite
  both declaring Apache-2.0, the Python package had no `py.typed` so type
  checkers ignored the stubs beside it, and every crate inherited the workspace
  readme, so the repository README, roadmap and all, rendered on eight library
  pages. Each publishable crate has its own now.

### Fixed

- **The Quickstart's first command did not work**, and neither did the one it
  became. `cargo run --release -p broker` asked which of nine binaries to run,
  because eight of them are demos and nothing set `default-run`. Corrected to
  `--bin felix-broker`, it starts and then exits: `FELIX_CONTROLPLANE_URL must
  be set for auth`. The page claimed you would see `QUIC listening on
  0.0.0.0:5000` and that "the broker is now ready to accept connections", and
  printed that command three times.

  `default-run = "felix-broker"` fixes the first half. The second half is
  intended. A broker validates client tokens against keys it fetches from the
  control plane and registers itself there for shard placement, so there is no
  unauthenticated mode. The docs had never said so.

  The Quickstart now opens with `felix-cluster up`, which starts a control
  plane, mints the credentials and brings up three brokers, then publishes
  through a non-owner and receives from the owner. That command existed the
  whole time and no getting-started page mentioned it. Every command and every
  block of output on the page was run to produce it.

  Also corrected: the landing page and Installation both told you to run the
  broker alone; the container instructions did the same with `docker run`; and
  Troubleshooting told you to set `FELIX_METRICS_BIND`, which nothing reads --
  the broker warns about that exact name, and the variable is
  `FELIX_BROKER_METRICS_BIND`.


- **Four timing-sensitive tests stopped reporting a slow machine as a broken
  invariant.** Each was a wall-clock assertion on a shared runner, each failed
  on a branch that could not have caused it, and between them they cost several
  investigations.

  `concurrent_durable_appends_share_a_flush` asserted a **wall-clock speedup**
  from group commit. A ratio cannot tell "the flushes coalesced" from "this
  machine could not put sixteen appends in flight for them to", which is how it
  read 0.70x on a two-core runner with nothing wrong. `DiskLog::flushes()` now
  exposes the flush count (one relaxed increment against an `fsync`), and the
  test asserts the thing itself: 64 appends produce 64 flushes serially and 5
  concurrently. Counting does not measure the machine.

  `an_inline_rollover_does_not_park_every_worker` allowed a fifth of one
  rollover for scheduling noise, described as "far above the scheduling noise
  even on a loaded box". CI falsified that twice, measuring 137 ms. The bug it
  catches parks every worker for the *whole* rollover, so half keeps a 2x margin
  on both sides instead of sitting next to the noise floor.

  `FELIX_TEST_TIMEOUT_SCALE` multiplies the setup deadlines in the cluster
  harness and the Raft chaos suite. Unset means 1, so a developer's run is
  unchanged and still fails fast on a genuine hang; CI sets `3` and the coverage
  job `5`. Raising the constants instead would have bought the same green while
  never noticing a hang on the machines fast enough to.

  Deliberately untouched: `losing_quorum_fails_writes_loudly_not_silently`
  waits on a leader noticing it has lost quorum, and that wait *is* the subject.
  Widening it would only make the test slower. It is
  serialised instead, which is what its module already says.

- **A cancelled idempotent publish no longer loses records silently.**
  `IdempotentProducer::publish_batch` advanced its sequence only after the
  broker answered. Dropping the future in between (a `timeout`, a losing
  `select!` branch) left the cursor pointing at a sequence the batch may
  already have been appended under. The next batch then went out under that
  spent number, and the broker's contract is to answer a remembered sequence
  *from memory without appending it*: the caller was told `Ok` and its records
  were discarded, with nothing reported anywhere.

  The producer now notices the cancellation and refuses to publish again,
  naming the reason and telling the caller to take a fresh producer id. The
  batch in doubt is the only one whose fate is unknown, and that is recoverable;
  silently dropping the ones after it was not. Covered by a cluster test that
  cancels a real publish and fails without the fix.

  Only reachable from Rust: neither the Python nor the TypeScript binding wraps
  idempotent producers.

### Changed

- **The Node package is `felix-client`, unscoped.** `@felix` on npm was already
  taken (there is an unscoped `felix` package, and the scope with it), so the
  six packages the release publishes are `felix-client` and one per platform,
  `felix-client-darwin-arm64` and friends. All six names were confirmed free.

  Unscoped rather than hunting for another scope: it is the same name the crate
  has on crates.io and the wheel has on PyPI, so one string covers every
  install instruction, and an unscoped name is first-come rather than colliding
  with a namespace someone else may hold. `publishConfig.access` went with the
  scope, since only a scoped package defaults to restricted.

  Nothing had been published, so this costs nothing but the rename.


- **The loopback MTU guarantee's buffer gate no longer moves with the MTU
  knobs.** It checks whether the host was tuned, as a proxy, because
  Linux clamps `SO_RCVBUF` to a stock ~208 KB and an untuned host cannot absorb
  the bursts the pin exists to survive. It was measured against the size about
  to be pinned, so when the discovery bound's default dropped to 4096 below the
  requirement fell from ~1 MiB of socket buffer to 256 KiB and **every stock
  Linux host silently started pinning the loopback MTU**. A routed-path hazard
  fix had no business changing who gets a loopback pin. The gate now reads the
  jumbo payload and nothing configurable.

  One behaviour goes with it: setting `FELIX_MTU_UPPER_BOUND` low on an
  *untuned* host no longer buys the guarantee. Asking for a smaller pin is not
  evidence of headroom.

- **MTU discovery is bounded below Linux's UDP GSO ceiling by default**
  (`4096`, was `16384`; macOS keeps `16384`). Linux packs a whole `sendmsg`
  batch into one IP datagram, so `MTU × segments` must stay under 65,535, and
  quinn batches up to 10, which puts the real ceiling at **6,553 bytes**. Above it
  the kernel rejects every batch with `EMSGSIZE`, which quinn does not recognise
  as a GSO failure (it falls back only on `EIO`/`EINVAL`), so the transmit is
  dropped *after* quinn has counted it as sent and delivery stalls permanently
  rather than degrading.

  Loopback was capped at 4096 when this was diagnosed; a **routed** path was
  not. That made the old default harmless on a 1500-byte network and fatal on a
  jumbo-frame one, and jumbo frames are what you buy for throughput. Every perf
  session set `FELIX_MTU_UPPER_BOUND=4096` by hand; that is now the default.

  `4096` rather than the exact `6553`: quinn's `MAX_TRANSMIT_SEGMENTS` is
  private to it, so the ceiling cannot be derived through its API, and 6,553
  breaks the moment that number rises. Two tests pin the invariant, and they
  check the non-macOS value from either host, so the check cannot quietly pass
  just because of the machine doing the editing.

- **A broker says so when the OS clamps its UDP socket buffers.** Linux accepts
  an oversized `SO_RCVBUF`/`SO_SNDBUF` and silently clamps it to
  `net.core.rmem_max`/`wmem_max`, which ship at around 208 KB against the 8 MiB
  Felix asks for. Bursts then overflow the socket and surface as QUIC
  retransmits, so the broker runs at a fraction of the host's capacity and looks
  healthy doing it. Nothing in Felix can raise a host limit, so the warning
  names the sysctls instead.

  **Deliberately unchanged: `publish_conn_pool` (4) and `publish_sharding`
  (`HashStream`).** Both were swept in an Azure session and both looked
  promising, but those runs were void. The generator was ignoring client
  environment config (#553), so the overrides never applied and the runs
  measured the defaults. Re-tested on a fixed generator, round-robin landed at
  912.6 MB/s, inside the 842–926 band every valid configuration occupied, and
  raising the broker's publish worker pool 4 → 16 measured slightly worse. The
  reasoning is now recorded next to each default so it is not re-litigated from
  the retracted numbers.


- **A Clients section in the docs, with a page per client.** Rust had its own
  page and everything else shared one, where TypeScript got two paragraphs.
  **Two URLs moved:** `/api/client-sdk/` is now `/clients/rust/`, and
  `/api/clients/` is now `/clients/overview/`. The Rust page also lost an error
  handling example that could never have compiled. It matched on
  `felix_common::Error` variants that do not exist, in a crate that is not one
  of `felix-client`'s dependencies.

- **The container images are published.** `ghcr.io/gabloe/felix-broker` and
  `ghcr.io/gabloe/felix-controlplane` went out with 0.4.1 and pull without
  credentials. Each release tags the full version, the minor series, and
  `latest` on non-prereleases.

  The docs said they were not published and told you to build your own; that
  was true when written and is not now. The Docker Compose, Kubernetes and
  installation pages now pull instead, and keep the build commands for running
  something unreleased.

  Images are signed with cosign, keyless, **over the digest and never the tag**,
  because a tag can be moved and a signature over one would follow it. The Kubernetes
  page carries the `cosign verify` invocation. The chart's image tag defaults to
  its `appVersion`, so a default install resolves to a published image with
  nothing to configure.


- **The data path is binary; JSON is compatibility only** (#550). Now that
  #549 put the routing key in the binary publish frame, the JSON encoding has
  no remaining reason to carry data-plane traffic. It measured **645.8 MB/s
  against 917** for the same keyed workload on the same rig, with user CPU up
  from 20% to 28%, and it buys nothing the binary frames do not now cover.

  `Publisher::publish_json` and `Publisher::publish_batch_json` are
  **deprecated** and will be removed in 0.6.0. Nothing routes through them any
  more: `publish_batch`'s fallback now calls the private keyed form directly, so
  it keeps working once the public surface goes.

  **The broker still accepts JSON publishes and will keep accepting them.**
  `ORIGINAL_V1_FLAGS` is frozen, so a client older than `FLAG_BINARY_PUBLISH_ACKED`
  or `FLAG_BINARY_PUBLISH_KEYED` is entitled to send them forever. What changed is
  that no current Felix client emits one except as a fallback it chooses itself,
  against a broker that did not advertise the frame it wanted.
  `felix_broker_json_publishes_total{frame="publish"|"publish_batch"}` counts what
  still arrives that way, which is the evidence a deployment would need before
  the arm could ever be dropped.

  `publish_idempotent` is unaffected. It is JSON because no binary layout carries
  a producer id and sequence yet, not for compatibility.
- **A broker refuses to start when its credential will expire with nothing able
  to renew it.** The broker's control-plane calls all read one token, and the
  heartbeat is among them, and the heartbeat *is* the lease renewal. A broker
  with an expired credential stops serving the shards it leads once the lease
  lapses. That is correct behaviour, and still an outage nobody chose.

  Joining a cluster (`FELIX_NODE_ID` set) with a token that carries an `exp` and
  neither `FELIX_NODE_REFRESH_TOKEN_FILE` nor `FELIX_NODE_TOKEN_FILE` now fails
  startup, naming both ways out. Previously it logged at `info` and ran fine
  until the token died. **Upgrade note:** a deployment passing an expiring
  `FELIX_NODE_TOKEN` by value must set one of the two files.

- **`FELIX_NODE_TOKEN_FILE` is re-read**, so a credential rotated by something
  outside the broker (a Vault agent, SPIRE, a sidecar) takes effect without a
  restart. It was read once at startup and never again, while the *refresh*
  token file was deliberately re-read every time; the asymmetry was the
  surprising half. A replacement that has already expired is declined rather
  than adopted, because swapping a working credential for a dead one turns
  someone else's rotation bug into this broker's outage.


- **Device flushes can go through `io_uring` on Linux** (#548), behind
  `FELIX_STORAGE_IO_URING=1`, default off. `IORING_OP_FSYNC` removes the
  `spawn_blocking` hand-off rather than shrinking it, and unlike running the
  sync inline it keeps the `await` as a yield point, so background rollover and
  retention still get scheduled. A perf session measured **956.7 MB/s against
  917.2** with it on. Every run was better, with no overlap between the
  distributions.

  The blocking pool stays as the fallback: a kernel too old for the opcode, or a
  container that forbids the syscall, falls back rather than failing. Durability
  must not depend on an optimisation being available.


- **Docs stopped calling shipped capabilities unbuilt.** The README, the docs
  site landing page, the overview, why-felix, the FAQ, the components and
  project-structure pages, `docs/architecture.md`, `docs/auth.md` and
  `docs/internal-protocol.md` all still listed broker-to-broker mTLS as future
  work; it shipped in M8 (#125, #126). Alongside it: `docs/architecture.md`
  said no metadata rides the control plane's Raft group, which M13 closed;
  `how-felix-works.md` named Raft and mTLS as unbuilt; the threat model called
  peer connection exhaustion unmitigated after #504 capped it, and credited
  #422 with closing forwarded-publish replay, which it does not:
  `ForwardPublish` carries no producer identity, so that case stands open.
  A wrong status marker on a *security* control misleads readers about what
  protects them.

## [0.4.1] - 2026-09-18

A throughput fix. Durable publishes to one shard were processed strictly one at
a time, so group commit (the mechanism that lets one device flush serve many
waiters) never had more than one waiter and every publish paid a full flush
alone. Nothing was lost or misordered, but the broker used only about half a
machine.

Also fixes the release job that shipped 0.4.0 with no Python wheels.

**No wire-protocol change.** `felix-wire` `VERSION` remains `1`,
`INTERNAL_VERSION` remains `1`, and no feature bit is added.

### Fixed

- **Concurrent publishes share a device flush again** (#535). Publishes for a
  shard queued to a single worker, and that worker awaited each one to
  completion, including the `fsync`, before taking the next. One publish was
  ever at the sync point, so the group-commit fan-in was **1 by construction**:

  ```
  1 flush / ~300 us = ~3,300 publishes/s per shard
  x 256 KB per batch = ~850 MB/s
  ```

  which is the per-broker ceiling measured on Azure NVMe, at ~50% CPU with half
  the cores idle, waiting on the disk instead of computing. It got *worse*
  with more publishers, who queued behind each other.

  The publish is now two phases. `claim_publish` consumes the offsets and
  reserves the commit turn; the transport calls it **serially, in arrival
  order**, so the order records land on disk is unchanged, and a client
  pipelining under `AckMode::None` keeps its send order.
  `complete_publish` awaits the flush and then appends and fans out under that
  turn, and is spawned, so several flushes overlap and group commit has
  something to coalesce. Measured fan-in on the transport-level test:
  **1.000 -> 9.5**.

  Ordering is unchanged and checked rather than assumed: `commit_order`'s unit
  tests, which are the deterministic proof that turns are granted in offset
  order regardless of arrival order, and
  `disk_order_cursor_order_and_delivery_order_agree_under_concurrency`.

- **The release job could never have built the Python wheels** (#534). It
  installed the binding with `maturin develop`, which requires an *active*
  virtualenv; `actions/setup-python` provides an interpreter and no venv. The
  failure took the wheel, sdist, attach and publish jobs with it, so 0.4.0
  shipped with no wheels and nothing on PyPI. Installation is now
  `pip install ./crates/felix-python`, which builds through maturin as the PEP
  517 backend. That is the same thing a user does.

  The job also ran *only* in `release.yml`. The Python client merged after
  v0.3.1 and every earlier release predates it, so its first execution in its
  life was the v0.4.0 tag build. It now runs in CI as well, on every change,
  using the same installation steps so the two cannot drift.

### Added

- **`FELIX_BROKER_PUB_FLUSH_CONCURRENCY`** (default `32`): how many durable
  publishes one publish worker may have awaiting their device flush at once. Offsets are
  still claimed serially, so this does not affect the order records land in; it
  decides how many flushes group commit gets to coalesce. `1` restores the
  0.4.0 behaviour of one flush at a time, which is also how the fix is tested:
  at `1` the fan-in is 1.000 and the regression test fails.

### Changed

- `FELIX_BROKER_PUB_WORKERS_PER_CONN` is documented for what it is. The pool is
  **process-wide**, built once before the accept loop, not per connection as
  the name and the old description both say. A stream-shard handle maps to one
  worker, so raising it spreads *different* shards across workers and cannot
  give one shard more than one. The name is misleading and a rename is tracked
  in #535.

### Performance notes

The per-broker figures published for 0.4.0 (**~977 MB/s at ~48% CPU**), and
the conclusion drawn from them that *"durable throughput scales by adding
brokers, not by adding cores per broker"*, describe this defect and not the
design. The measurements were accurate but the architectural inference was
wrong. Replacement numbers need a rig session against 0.4.1 and are deliberately
not guessed at here.

## [0.4.0] - 2026-09-18

The multi-node hardening release. 0.3.0 made a cache into something you can
subscribe to; 0.4.0 makes the cluster something you can authenticate, package,
and reason about formally. Every broker-to-broker link can now be mutually
authenticated, every control-plane endpoint requires a credential, the whole
deployment ships as a Helm chart, and a TLA+ model of the lease and promotion
protocol found a safety defect that reading had not.

Felix also stopped being a Rust-only project: there is a **Python client**, a
binding over the Rust one rather than a reimplementation, gated by a
conformance catalogue that the next language will have to pass too.

**No wire-protocol break.** `felix-wire` `VERSION` remains `1` and
`INTERNAL_VERSION` remains `1`. The one new capability is a negotiated feature
bit, `FEATURE_IDEMPOTENT_PRODUCER`. A 0.3.x client and a 0.4.0 broker
interoperate byte-for-byte on everything they both know.

### Added

- A TLA+ model of one shard's lease, replication and promotion protocol, at
  `docs/formal/FelixShard.tla`, checked with TLC by `task tla:check` and in
  CI. It holds no-two-leaders, acknowledged-records-survive,
  acknowledged-records-agree and no-truncation-below-the-mark under clock
  drift, lost heartbeats, lost reports, and a broker paused between admitting
  a write and committing it. Three configurations are expected to fail and
  are held to it: one with no safety interval and one with the commit-time
  lease check removed, which show each is load-bearing, and one with
  promotion as the design writes it, which finds that a leader report older
  than the last acknowledgement can promote a replica missing an
  acknowledged `Quorum` record. Promotion by (last generation, length)
  passes, and is the rule to move to (#420).

- Idempotent producers (#422). A client asks the broker for a producer id
  (`producer_init`) and sends its batches as `publish_idempotent` with a
  per-shard sequence; the shard's leader appends the sequence it expects,
  answers a re-send of one it already holds with the original outcome and no
  second append, and refuses a gap, an unknown producer, or a sequence older
  than it remembers with a typed `publish_refused`. A batch for a shard led
  elsewhere is refused with the leader's address rather than forwarded.
  Negotiated as `FEATURE_IDEMPOTENT_PRODUCER`. `ClusterClient::idempotent_producer`
  and `Client::idempotent_producer` re-send under the same sequence after an
  ambiguous outcome, follow a not-leader refusal, and end on any other. The
  sequences live in the leader's memory: a new leader answers
  `unknown_producer`, so a batch in flight across a failover is reported rather
  than silently landed or dropped.

- A leader rebuilds a halted follower itself. A follower whose log diverged
  from the leader's, or that refused a bootstrap because it held records of
  its own, is told to discard its copy of the shard (`ReplicateRebuild`,
  kind 24) and shipped again from the leader's oldest surviving record. It
  happens under a policy: `FELIX_REPLICATION_REBUILD_MAX_CONCURRENT` caps
  how many followers a broker rebuilds at once (default `1`; `0` leaves every
  halt to an operator, as before) and `FELIX_REPLICATION_REBUILD_BYTES_PER_SEC`
  paces the transfer. A fenced halt is never rebuilt, and a follower that
  predates the message stays halted until it is upgraded (#424).
- Broker-to-broker mTLS (#125). With `FELIX_INTERNAL_TLS_CERT`,
  `FELIX_INTERNAL_TLS_KEY` and `FELIX_INTERNAL_TLS_CA` set (all three or
  none), every peer connection is mutually authenticated against the CA, and
  the certificate's DNS name is the broker's identity: a dialler verifies the
  listener's certificate against the node id it dials, and the listener checks
  the node id a peer claims in `Hello` against the certificate it presented. A
  peer with no certificate, an untrusted or expired one, or one issued to a
  different name is refused. The certificate and key are re-read every 30s,
  so a renewal is picked up by the next handshake without a restart and
  without dropping connections already up. Without the three variables the
  peer link is encrypted but unauthenticated, as before, and startup now
  warns. Node ids must be valid DNS names under mTLS. The cluster test
  harness runs every cluster test under mTLS.
- A Helm chart, at `deploy/helm/felix`, for the control plane and a broker
  cluster. The control plane is a Deployment over Postgres, rolling one
  instance at a time with none unavailable, or a StatefulSet under the Raft
  backend with a volume per member and the peers map derived from the
  release. Brokers are a StatefulSet whose pod name is the node id, with a
  volume each, the pod IP advertised to peers and the pod's DNS name to
  clients, the credential and Postgres URL taken from Secrets the operator
  creates, probes and a preStop-plus-drain grace period the chart derives,
  PodDisruptionBudgets that keep a replication-factor-three quorum, anti-
  affinity and zone spread, a NetworkPolicy that admits the internal port
  from brokers only, and optional peer mTLS issued per pod by cert-manager's
  CSI driver. Value combinations that are each fine alone and wrong together
  (an even Raft group, a budget wider than the replica count, a drain longer
  than its grace period, a backend without its store) refuse to render.
  `task chart:check` lints and renders it every way `ci/` describes and
  asserts those properties on the output; CI runs it (#131, #132).
- **A Python client** (#392, #393, #395), as a binding over the Rust client
  rather than a reimplementation, so the two cannot drift in behaviour. Both a
  synchronous and an asyncio surface, covering publish and subscribe, consumer
  groups, cache watches and multi-shard subscriptions. It is gated by a
  conformance catalogue (`scenarios.toml`) that every future client must pass:
  Python claims every required scenario and leaves two optional ones
  unclaimed: `at_least_once` does not carry a routing key, and a prefix watch over a multi-shard cache needs one watch per shard.
  Release wheels are built in CI.
- **Container images** for the broker and the control plane (#405), built and
  smoke-tested in CI, which is what the Helm chart above deploys.
- **Refresh tokens and `POST /token/refresh`** (#402). 0.3.1 raised the
  exchanged-token TTL as a stopgap because a broker read its credential once
  and held it forever; this is the real fix. A refresh rotates within a family,
  re-evaluates RBAC on every use (so a grant removed since the last exchange
  stops working without waiting for a re-exchange), and a replayed token
  revokes the whole chain. Brokers refresh their node credential instead of
  holding it for their lifetime (#404).
- **Configuration that refuses to be wrong quietly.** An unrecognised
  `FELIX_*` variable is reported as a typo instead of silently taking a default
  (#499), and settings that are each fine alone and wrong together are refused
  at startup (#509). `--print-config` prints the effective configuration with
  every credential redacted, so it can be pasted into an issue (#500).
- **Day-0 bootstrap is audited** (#506), with its scope containment pinned by
  test. It logged nothing at all before.
- **A broker names the replicas replication has stopped for** (#485), so a
  halted follower is visible instead of inferred from lag.
- **Segments record where each leadership generation began** (#466), which is
  what lets a follower resume at a generation boundary and a leader drop a
  divergent suffix.
- **An unknown internal frame kind is refused rather than fatal** (#496). A
  newer peer sending a kind an older one does not know no longer ends its
  control loop.
- `--slow-subscribers` in the load generator (#382), for measuring
  slow-consumer isolation rather than asserting it.
- The protocol decoders are fuzzed, with every target run in CI (#480).

### Performance

- **Replication stopped being a timer.** A pass ships on a durable append
  instead of waiting for the next tick (#457), ships every shard concurrently
  rather than one after another (#471), and advances the quorum mark at the
  **majority** instead of at the slowest follower (#478). A pass's replica
  reports now share one control-plane request (#494). Together these are what
  make a `Quorum` acknowledgement a measurement of replication rather than of a
  2s sweep.
- **The cache write path group-commits** like the stream path (#390).
- **A commit turn is released to one publisher rather than all of them**
  (#511), so a wake-up does not thunder.
- **Placement uses bounded-load rendezvous hashing** (#388), so shards spread
  evenly instead of piling onto whichever node scores highest.

### Fixed

- Replica reports (what a shard's leader says about which replicas hold its
  log) are now written to the control plane's store instead of kept in the
  memory of the instance that received them. With several control-plane
  instances over one Postgres, promotion could run on an instance that had
  never seen the report, so a `Quorum` acknowledgement released on it could
  not be made good at failover (#409). Under Raft the report is a log command,
  restamped with the leader's clock like a heartbeat. A report is stamped with
  the store's clock and judged against it, so freshness is no longer a
  subtraction between two hosts' clocks under Postgres; a deleted assignment
  now takes its report with it.
- **A `Quorum` acknowledgement could outrun what the replicas held.**
  A follower can no longer confirm past the batch it was sent (#427), the
  leader holds the quorum mark when a replica report did not land (#434), and
  a broker may only report positions for shards it leads (#430).
- **Clocks are no longer compared across hosts.** The lease is anchored at the
  heartbeat's *send*, not its response (#426); liveness expiry is judged by one
  clock rather than one per instance (#439); the leader stamps a heartbeat
  rather than whichever instance received it (#475); and a replica report is
  judged on the clock that stamped it (#484).
- **Storage durability gaps.** A failed fsync now poisons the segment writer
  rather than letting the next append proceed as if the disk had kept its word
  (#428); the compaction directory swap is crash-safe (#429); and a sparse
  index entry may not point inside the segment header (#483).
- **A follower resumes at the generation boundary rather than at zero** (#477),
  and a leader drops a divergent suffix left by a previous generation (#467).
- A subscriber id is never reused (#397).
- A forwarded publish is bounded by the ack budget (#399).
- An unknown stream reports zero shards rather than one (#400).
- A bootstrap whose ranges *meet* is accepted, rather than requiring an exact
  match (#432).
- Shard assignments cascade on delete in the in-memory store too (#398).
- `felix-common` builds on its own default features (#468).

### Security

- A forwarded publish or cache operation now carries the client's own bearer
  token, and the owning broker verifies it before writing: against the
  tenant's keys, for `stream.publish` on that stream or `cache.read` /
  `cache.write` on that cache. The owner used to re-check ownership and
  generation only, so anything that could reach the internal port could
  append to any tenant's stream with no credential (#503). The credential
  rides two new internal kinds, `AuthorizedForwardPublish` (22) and
  `AuthorizedForwardCacheOp` (23); the legacy kinds still decode and are
  refused `Unauthorized`. During a rolling upgrade, an upgraded broker falls
  back to the legacy kind toward an owner that predates it, while an old
  broker's forwards to an upgraded owner fail until it is upgraded. See the
  upgrade notes.
- The control-plane resource API now requires a Felix bearer token on every
  endpoint. Tenants were created, listed and deleted, and namespaces, streams
  and caches managed, with no credential at all, while `/v1/nodes` next to
  them returned `401`. Namespaces, streams and caches take `ns.manage`,
  `stream.manage` or `cache.manage` over the object from a token minted for
  that tenant, with listings filtered to the caller's scope; the tenant catalog
  takes `tenant.manage:cluster:*`; the `snapshot` and `changes` feeds take
  `node.view:cluster:*`, the broker credential that already read the
  shard-assignment watch. The credential is checked before existence, so a
  tenant with no keys answers `401` rather than a `404` that says whether it
  exists.
- **Inbound connections on the internal listener are bounded** (#505), by
  `FELIX_INTERNAL_MAX_INBOUND_CONNECTIONS` and
  `FELIX_INTERNAL_MAX_INBOUND_PER_SOURCE`. This outlives mTLS: an
  authenticated peer looping on a bug exhausts a listener exactly as a hostile
  one does.
- **Every refused credential is counted and logged** (#519), so a
  misconfigured broker or an attacker is visible rather than silent.

### Changed

- A broker presents `FELIX_NODE_TOKEN` / `FELIX_NODE_TOKEN_FILE` on the
  metadata sync as well, and accepts one without `FELIX_NODE_ID`: a standalone
  broker pointed at a control plane needs it to learn any stream. Without one
  it still starts, warns once, and has its sync refused.
- The RBAC object grammar accepts `stream:{tenant}/*/*` and `cache:{tenant}/*/*`,
  the tenant-wide forms token exchange already expanded `tenant.manage` to;
  the control plane's own parser had refused them. A wildcard namespace under
  a named leaf is still refused.
- The workspace was reorganised to Rust conventions (#391): `foo.rs` + `foo/`
  throughout, with `unreachable_pub` and `mod_module_files` enforced through
  `[workspace.lints]`.
- The replica-report shapes are shared rather than redeclared, and the
  lifecycle is typed (#447).

### Known limitations

- **Promotion can pick a replica missing an acknowledged `Quorum` record**
  (#527). Promotion reads the leader's last report, so a leader that
  acknowledges and then dies before its next report leaves a fresh report
  naming a replica that never received it. Report expiry does not close it:
  the report is recent, only older than the acknowledgement. The guarantee still
  holds against every fault the suite injects. The TLA+ model added in this
  release is what found the interleaving the suite does not reach. Promotion by greatest (last generation,
  length) closes it and is the rule to move to.
- **Shard rebalancing is not implemented** (#130). A shard whose leader is
  alive is never moved, so adding a broker adds capacity for *new* placements
  only. Scaling a broker StatefulSet up will not migrate existing shards onto
  the new pods.
- **A retried Raft proposal can answer `409` for a write that succeeded**
  (#529), so a provisioning script can be told a tenant it just created already
  exists.
- **There is no rate limiting in the control plane** (#524), and an
  unauthenticated caller can force a JWKS fetch per request by presenting a
  token with an unknown `kid`.
- Published throughput and latency figures remain **RF=1 `Leader`**. The
  harness can now seed `Quorum` streams (#526), but the numbers are not taken
  yet (#425, #375).

## [0.3.1] - 2026-09-16

A real-IdP patch. The 0.3.0 token exchange quietly assumed two things that were
true of the test identity provider and false of Microsoft Entra ID: that a
JWKS key advertises its own algorithm, and that a broker credential minted for
fifteen minutes is long enough. Neither holds against a real Entra tenant, and
0.3.0 could not authenticate against one at all. This release fixes that. No
wire-protocol change; `felix-wire` `VERSION` remains `1`.

### Fixed

- **The control plane rejected every Microsoft Entra ID token** (#371). Entra's
  JWKS keys omit the optional `alg` member (RFC 7517 §4.4), and the exchange
  required it, so a valid RS256 token came back `401 invalid token`. The key's
  algorithm is now checked only when the JWKS actually states one, still bounded
  by the key-type match; an alg-less key verifies against the algorithm the
  token itself declares. 0.3.0 cannot complete a token exchange against Entra;
  0.3.1 can.

### Added

- **`FELIX_EXCHANGE_TOKEN_TTL_SECONDS`** (#371): the lifetime of an exchanged
  Felix token, default `900`. A broker reads its node credential once and holds
  it for its whole lifetime without refreshing, so the fixed 15-minute TTL
  dropped every broker out of the cluster a quarter-hour in. Raising the TTL
  keeps a long-lived node authenticated; it is a stopgap, with proper token
  refresh tracked as follow-up work.

## [0.3.0] - 2026-09-15

The composed-semantics release. A cache stopped being something you can only
poll: you can subscribe to a key, join with current state already in hand, and
fold deltas into durable sums. These compose because each one is a reading of
the same log. A consumer group now survives failover *whole*: the dead-letter
list travels with the shard along with the cursor.

**No wire-protocol break.** `felix-wire` `VERSION` remains `1`. Every new
capability is a negotiated feature bit (`FEATURE_CACHE_WATCH`,
`FEATURE_CACHE_WATCH_RETAINED`, `FEATURE_COUNTERS`). A 0.2.0 client and a
0.3.0 broker interoperate byte-for-byte on everything they both know, and a
client never sends a request the broker did not advertise. The internal
broker-to-broker protocol grew six message kinds (16–21), which is how that
protocol evolves; an older peer answers an unknown kind with a typed refusal
rather than a misparse.

### Added

- **Keyed cache watch** (#348). `cache_watch` subscribes to one key or key
  prefix; every applied write is delivered in the shard's write order with its
  log offset, deletes included as tombstoned changes. Resume by offset replays
  from the cache's log and joins live delivery with no gap and no duplicate,
  which is tested under concurrent writes at join time. An offset compaction has
  collapsed is answered with a marked snapshot of current values
  (`resnapshot`), never a silent gap. A watch that falls behind is **ended
  loudly** with `cache_watch_lagged` naming the first missed offset (filtered
  offsets are sparse, so a drop could never be read from an offset jump), and
  re-watching from that offset is gapless.
- **Retained delivery on a watch** (#349). Ask for `retained` and receive each
  matching key's current value first, at the offset of the write that
  produced it, then live changes: join a presence roster and hold it
  immediately, no polling. `retained_count` makes "your state is now complete"
  an explicit moment, and joining an empty key a definite zero instead of a
  silence. Survives failover: a promoted replica serves the retained value
  from its rebuilt index, at the original offset.
- **Counters** (#350). `counter_add` appends a signed delta and answers with
  the sum *including it*, so one round trip increments and tells you where you
  stand. Scoped and routed exactly like cache keys, stored beside the cache
  (a counter and a cache value sharing a key are unrelated). The sum survives
  restart, compaction (which collapses applied deltas into a checkpoint
  without renumbering the log), and leader failover, where the promoted
  replica folds the true sum from its shipped log and keeps counting.
  **At-least-once**: a retried add after a lost
  acknowledgement double-counts; the decision and its failure mode are
  recorded in `docs/projections.md`.
- **The dead-letter list replicates with its shard** (#362). Group state now
  fails over whole: a promoted leader resumes each group where it had reached
  *and* lists what it had given up on, and an operator's redrive works there.
  Before this, promotion silently forgot exactly the records an operator had
  been told to look at. Entries recorded under the earlier on-disk layout are
  still listed and discardable.
- **Client API**: `watch_cache` / `watch_cache_retained` (typed `Lagged` and
  `resnapshot` surfaces), `counter_add` / `counter_get`, each feature-gated on
  the broker's advertisement before anything is sent.

### Fixed

- A publish forwarded between brokers now lands on the shard it was routed
  for (#356).
- Control-plane readiness is proven against a database that can fail (#358),
  and the rolling-restart and Raft-chaos test harnesses retry a dead
  connection against a re-probed rotation instead of a stale snapshot
  (#359, #364), which is the load-balancer behaviour they model.

### Known limitations

- A prefix watch reads one shard; watching a whole multi-shard cache means one
  watch per shard, with no client helper yet.
- Counters carry no dedupe identity, so retried adds can double-count, and a
  cache watch does not see counter changes.
- A cache still declares no consistency level: its writes carry the `Leader`
  guarantee, not `Quorum`.

The status table
(https://gabloe.github.io/felix/getting-started/what-felix-is-for/) remains
the per-capability source of truth.

## [0.2.0] - 2026-09-07

Durable streams. A stream registered with `durable: true` now persists every
record before acknowledging it, replays it after a restart, and lets a
subscriber resume from an exact offset.

**No wire-protocol break.** `felix-wire` `VERSION` remains `1`. The new
capabilities are negotiated flag bits, so a 0.1.1 client and a 0.2.0 broker
still interoperate: they agree on the original flag set. Negotiating
capabilities instead of bumping a version is what makes this work.

**Durable storage is opt-in and off by default.** Nothing persists unless the
broker is started with `FELIX_DURABLE_STORAGE_DIR` *and* the stream is
registered durable. The on-disk format is version 2; there is no version 1 to
migrate from, because durable storage did not exist in 0.1.1.

**Clustering is not in this release.** It contains broker membership plumbing
(brokers can register, heartbeat, and appear in a control-plane listing), but
nothing routes across brokers. A client still talks to one broker and gets
exactly what it got in 0.1.1. See *Known limitations* below.

### Added

- **Durable single-node log.** A log-structured segment store behind the broker:
  records are never rewritten, a torn tail is repaired on startup while interior
  corruption refuses to start, and indexes are derived rather than trusted.
  Group commit means one device flush serves many appends. Configured with
  `FELIX_DURABLE_STORAGE_DIR`, `FELIX_DURABLE_SEGMENT_BYTES`, and the fsync
  policy (`none`, `periodic`, `on_commit`). (#173, #174)
- **Resumable subscriptions over the wire.** `Subscribe` carries an optional
  `start`: `latest` (the default, and what every older client sends),
  `earliest`, or an exact offset. Every delivered event carries its offset.
  History read from disk joins live delivery with no gap and no duplicate.
  Asking for an offset retention has discarded is a typed error, not a silent
  restart at the tail. (#197)
- **Retention on durable logs.** `FELIX_DURABLE_RETENTION_BYTES` and
  `FELIX_DURABLE_RETENTION_SECONDS` bound a stream's growth by deleting the
  oldest sealed segments. Unset means unbounded, which remains the default. (#203)
- **Capability negotiation for stream authentication.** A client offers
  `Auth.client_flags` and the broker answers `AuthOk.server_flags`. A peer that
  predates negotiation exchanges a plain `Ok`, and the only safe reading of that
  silence is the original flag set. (#170)
- **Binary publish acknowledgements**, so an acked publish no longer pays for a
  JSON round trip. (#167)
- **Broker cluster membership** (control plane only, see *Known limitations*):
  a Node resource model, membership persisted in both stores with an ordered
  changefeed, heartbeat and liveness expiry, broker-side registration and
  graceful deregistration, an operator listing at `GET /v1/nodes`, and
  Prometheus metrics for the fleet. (#218, #219, #220, #221, #222, #223)
- **Documentation site** migrated from MkDocs to Astro Starlight, with the
  durable segment format, storage performance, and delivery semantics written
  up. (#165, #166, #169, #174)
- Demos for lossy and lossless state settlement and for slow-consumer
  isolation. (#163)

### Fixed

- **Lossless publishing was not lossless end to end.** (#171)
- **The backlog-to-live handoff dropped records.** Reading history before
  registering a subscriber loses any publish landing in between; the handoff is
  now ordered so it cannot. (#191)
- **A failed rollover is now terminal.** A rollover fails on a failed fsync or a
  failed file creation, and both mean the log can no longer honour what it has
  already acknowledged. It rejects further appends rather than continuing
  quietly. (#196)
- **An inline rollover no longer parks every Tokio worker.** The segment set is
  behind a synchronous lock; held across a rollover's device flushes it stalled
  everything else on the runtime. It also stopped appends being rejected outright
  under rollover contention: six runs in twenty became zero in twenty. (#217)
- **Record header checksums (format v2)**, plus cancellation, startup, and
  hydration defects found in review. (#178)
- **MTU black-hole collapse on Linux**, where a path MTU below the probed size
  silently destroyed throughput. Acked publishes are now pipelined. (#200, #202)
- Durability, ordering, and recovery defects from successive reviews of the
  durable log. (#176, #179, #180)
- Cursor identity is pinned to disk offsets, and the broker proves its catalog
  seeded before reporting ready. (#180)

### Changed

- **An fsync was cut from the rollover path.** A freshly created and therefore
  empty index file was being flushed. Median p999 on the default inline path
  improved from 5.12ms to 3.98ms (−22%), and max from 61.8ms to 47.0ms (−24%).
  Background rollover was added alongside it and ships **disabled**, because it
  measured worse: `F_FULLFSYNC` does not overlap with concurrent writes, so
  moving a rollover's flushes off the append lock stops confining them rather
  than hiding them. (#192)
- Performance is now measured on a Linux 16 vCPU VM in addition to macOS, since
  the two platforms' fsync semantics differ enough to invert a result. (#201)

### Dependencies

- `opentelemetry` 0.31.0 → 0.32.0, `opentelemetry-otlp` 0.31.1 → 0.32.0,
  `opentelemetry_sdk` 0.31.0 → 0.32.1, `tracing-opentelemetry` 0.32.1 → 0.33.0.
  These four are version-locked to each other and have to move together.
- `sqlx` 0.8.6 → 0.9.0. Its `SqlSafeStr` bound means `sqlx::query` now takes
  only `&'static str`, so dynamic statements need `AssertSqlSafe` and a reason.
- `base64` 0.22 → 0.23, `bytes` 1.11 → 1.12, `dashmap` 6.1 → 6.2,
  `uuid` 1.21 → 1.24, `socket2` 0.6.2 → 0.6.5, `rcgen` 0.14.7 → 0.14.9,
  `metrics` 0.24.3 → 0.24.6, `serde_json` 1.0.149 → 1.0.151.
- `h2` → 0.4.16 for RUSTSEC-2026-0258.

### Known limitations

- **No clustering.** The membership endpoints added here are a registry. No
  traffic crosses a broker, brokers do not talk to each other, and there is no
  sharding, replication, or failover. Placement lands in M3, cross-broker
  forwarding in M4.
- **The membership endpoints are not authenticated.** Registration, heartbeat,
  drain, and deregister accept any caller that can reach them; only the operator
  read endpoints require a token. Safe on a trusted network, not on an open one.
  Tracked in #126.
- **At-most-once delivery.** Slow subscribers drop under the default policy.
  Durable streams make the *record* recoverable (a subscriber can resume from
  an offset), but nothing redelivers automatically.
- Single-region, single control-plane instance.

### Upgrading from 0.1.1

No code changes are required, and no configuration becomes mandatory. Every
addition above is opt-in.

- 0.1.1 clients work against a 0.2.0 broker unchanged. Capabilities are
  negotiated, so an older client simply does not offer the new flags.
- Durable storage stays off until `FELIX_DURABLE_STORAGE_DIR` is set. Setting it
  is not sufficient on its own: a stream must also be registered `durable: true`.
- If you do enable durable storage, decide the fsync policy deliberately.
  `periodic` (the default) bounds loss to one interval; `on_commit` loses
  nothing acknowledged and costs milliseconds per publish.
- `segment_size_bytes` is a latency knob as well as a recovery knob. Below a few
  MiB, tail latency is dominated by rollover flushes. Prefer the 256 MiB default
  unless restart time is really the binding constraint, and measure the tail
  if you change it.

## [0.1.1] - 2026-08-09

Maintenance release. No wire-protocol changes. `felix-wire` `VERSION` remains `1`,
and 0.1.0 clients interoperate with 0.1.1 brokers.

The headline items are two correctness fixes in the subscriber path and a set of
new per-connection resource limits that are enabled by default.

### Added

- Per-connection publish and subscription limits, configurable via
  `FELIX_BROKER_PUBLISH_CONN_INFLIGHT_BYTES` (default 16 MiB) and
  `FELIX_MAX_SUBSCRIPTIONS_PER_CONN` (default 4096). Previously a single
  connection could occupy the entire process-wide publish budget. (#145)
- `FELIX_PUB_INGRESS_WAIT` and `FELIX_SUB_QUEUE_POLICY` to select ingress
  backpressure and subscriber-queue overflow behavior. (#145)
- SIGTERM-aware graceful shutdown for the broker, so in-flight work drains
  instead of being cut off at process exit. (#139, #153)
- Resource sampling in the soak harness: CPU, memory, and queue-depth series
  captured across a run. (#156)
- Benchmark regression gate on pull requests, plus historical benchmark
  dashboards published with the docs. (#147, #149, #152)

### Fixed

- **Subscriber queue depth accounting race.** Depth is now released by RAII on
  the queued item, so a dropped receiver, a cancelled `recv`, or a channel
  teardown can no longer leak depth and wedge a subscriber's backpressure
  signal. The process-global depth counter was replaced by per-stream deltas. (#157)
- **Subscription ID collisions and fanout delivery loss.** Subscription IDs are
  now broker-assigned, and per-connection writers are created atomically, fixing
  events being routed to the wrong subscriber or dropped entirely under
  concurrent subscribe. (#148)
- Removed two `unsafe impl Send` blocks that asserted nothing, since both types were
  already `Send + Sync` by their fields. Replaced with `const _` assertions that
  fail the build at the definition if a future field breaks the property. (#140, #153)
- Bounded attacker-declared payload counts in the wire decoder before
  allocating, closing an allocation-abort denial-of-service path on binary batch
  frames. (#140, #153)
- Soak harness resource settling and reporting. (#158)
- Benchmark dashboards now load Chart.js locally rather than from a CDN, and
  benchmark data paths were corrected. (#150, #151)
- Core shards disabled in performance workflows, which were causing spurious
  regression reports. (#155)

### Changed

- Split the four largest modules into focused submodules: `felix-wire`
  (1641 lines), `felix-broker` (1986), and the QUIC `publish` (4231) and
  `subscribe` (3346) handlers. No public paths changed; every item is
  re-exported from its original location. (#159)
- Crate versions are now inherited from `[workspace.package]` via
  `version.workspace = true`, so a release bump is a single-line edit. (#160)
- Minimum supported Rust version raised to 1.97. (#146)
- Licensing clarified per path: `felix-wire`, `felix-client`, `felix-common`,
  `felix-transport`, and `felix-conformance` are Apache-2.0; the broker,
  control plane, and remaining crates are Elastic-2.0. See
  [LICENSING.md](LICENSING.md). (#145)

### Dependencies

- `tokio` 1.49 → 1.50, `rand` 0.9.2 → 0.10.0, `tempfile` 3.26 → 3.27,
  `tracing-subscriber` 0.3.22 → 0.3.23, `opentelemetry-otlp` 0.31.0 → 0.31.1.
- CI: `actions/deploy-pages` 4 → 5, `actions/upload-pages-artifact` 4 → 5.

### Upgrading from 0.1.0

No code changes are required. Two things to check before deploying:

1. The new per-connection limits are **on by default**. A deployment that
   sustains more than 16 MiB of in-flight publish bytes or more than 4096
   subscriptions on a single connection will now be throttled where it
   previously was not. Raise
   `FELIX_BROKER_PUBLISH_CONN_INFLIGHT_BYTES` / `FELIX_MAX_SUBSCRIPTIONS_PER_CONN`
   if that describes your workload.
2. Building from source now requires Rust 1.97.

## [0.1.0] - 2026-08-07

Initial public milestone: QUIC transport, JSON and binary wire framing,
in-process pub/sub broker with bounded subscriber queues and slow-consumer
isolation, ephemeral cache, tenant/namespace/stream registries, RBAC and Felix
token authorization, a control plane with a Postgres-backed store, a Rust client
SDK, and a protocol conformance runner.

[Unreleased]: https://github.com/GetFelix/felix/compare/v0.8.1...HEAD
[0.8.1]: https://github.com/GetFelix/felix/compare/v0.8.0...v0.8.1
[0.8.0]: https://github.com/GetFelix/felix/compare/v0.7.3...v0.8.0
[0.7.3]: https://github.com/GetFelix/felix/compare/v0.7.2...v0.7.3
[0.7.2]: https://github.com/GetFelix/felix/compare/v0.7.1...v0.7.2
[0.7.1]: https://github.com/GetFelix/felix/compare/v0.7.0...v0.7.1
[0.7.0]: https://github.com/GetFelix/felix/compare/v0.7.0-preview.2...v0.7.0
[0.7.0-preview.2]: https://github.com/GetFelix/felix/compare/v0.7.0-preview.1...v0.7.0-preview.2
[0.7.0-preview.1]: https://github.com/GetFelix/felix/compare/v0.6.2...v0.7.0-preview.1
[0.6.2]: https://github.com/GetFelix/felix/compare/v0.6.1...v0.6.2
[0.6.1]: https://github.com/GetFelix/felix/compare/v0.6.0...v0.6.1
[0.6.0]: https://github.com/GetFelix/felix/compare/v0.6.0-preview.9...v0.6.0
[0.6.0-preview.9]: https://github.com/GetFelix/felix/compare/v0.6.0-preview.8...v0.6.0-preview.9
[0.6.0-preview.8]: https://github.com/GetFelix/felix/compare/v0.6.0-preview.7...v0.6.0-preview.8
[0.6.0-preview.7]: https://github.com/GetFelix/felix/compare/v0.6.0-preview.6...v0.6.0-preview.7
[0.6.0-preview.6]: https://github.com/GetFelix/felix/compare/v0.6.0-preview.5...v0.6.0-preview.6
[0.6.0-preview.5]: https://github.com/GetFelix/felix/compare/v0.6.0-preview.4...v0.6.0-preview.5
[0.6.0-preview.4]: https://github.com/GetFelix/felix/compare/v0.6.0-preview.3...v0.6.0-preview.4
[0.6.0-preview.3]: https://github.com/GetFelix/felix/compare/v0.6.0-preview.2...v0.6.0-preview.3
[0.6.0-preview.2]: https://github.com/GetFelix/felix/compare/v0.6.0-preview...v0.6.0-preview.2
[0.6.0-preview]: https://github.com/GetFelix/felix/compare/v0.5.0...v0.6.0-preview
[0.5.0]: https://github.com/GetFelix/felix/compare/v0.4.1...v0.5.0
[0.4.1]: https://github.com/GetFelix/felix/compare/v0.4.0...v0.4.1
[0.4.0]: https://github.com/GetFelix/felix/compare/v0.3.1...v0.4.0
[0.3.1]: https://github.com/GetFelix/felix/compare/v0.3.0...v0.3.1
[0.3.0]: https://github.com/GetFelix/felix/compare/v0.2.0...v0.3.0
[0.2.0]: https://github.com/GetFelix/felix/compare/v0.1.1...v0.2.0
[0.1.1]: https://github.com/GetFelix/felix/compare/v0.1.0...v0.1.1
[0.1.0]: https://github.com/GetFelix/felix/releases/tag/v0.1.0
