# Felix semantics

The behavioural contract: what an acknowledgement means, what survives what, and
where each guarantee stops.

**Every normative claim below names the test that holds it.** A guarantee with
no test behind it is an intention, and this document has been wrong before by
describing intentions in the present tense. Where something is not enforced, it
says so rather than omitting it.

Written for the replicated, multi-broker system. It replaces the single-node MVP
contract, which described a system that no longer exists: at-most-once
delivery, no authorization, no durability.

## What an acknowledgement means

An acknowledgement is the only promise Felix makes about a record, and what it
promises depends on two settings that are chosen separately.

### Durability: `FsyncMode`

Where the record is when the broker acknowledges it.

| Mode | An ack means | Lost by |
| --- | --- | --- |
| `None` | The record is in the page cache | Losing the machine |
| `Periodic { interval }` | The record is in the page cache, and will be fsynced within `interval` | Losing the machine within `interval` of the write |
| `OnCommit` | The record is fsynced | Nothing short of the disk failing |

`Periodic` is the default. `OnCommit` is the only setting under which an
acknowledged record survives the loss of the machine, and group commit is what
keeps it affordable: one flush serves every waiter queued behind it.

A crash mid-append leaves a **torn tail**, which recovery repairs by discarding
the incomplete record, which was never acknowledged. Corruption in the *interior*
of a segment is refused instead: the broker will not start. Refusing to start
beats silently losing an acknowledged record. Power loss can also leave the
end of the active segment as zeros inside the file's length; that is repaired
the same way, while zeros with data after them are refused.

**An error is not a "no".** A publish or cache write that fails after the
broker has written it (a failed fsync, a lost connection, a cancelled request)
is indeterminate: the record may be on disk, may be replicated, and may be
read back or delivered on replay. Only a refusal before anything is written
(an authorization, validation or idempotent-sequence error) means the record
does not exist. A failed fsync also stops that shard's log: every later write
to it fails until the broker restarts and recovery reads back what actually
reached the disk. A per-shard Raft member does not wait for the restart: once
the disk takes writes it reopens as a new copy (the old directory is kept
as `.kept`). With other copies alive it catches up from its group. With one
copy, or when every copy rotated, the shard is held until an operator
re-forms it (`docs/per-shard-raft.md`, "Re-forming a group"); it never
serves an empty log.

> Held by `crates/server/felix-storage/src/disk_log/` recovery tests, including
> `a_crash_before_the_header_is_written_leaves_the_log_openable`,
> `a_crash_while_preparing_a_rollover_leaves_the_log_openable`, and
> `a_crash_while_sealing_a_retired_segment_loses_nothing`.

### Consistency: how many brokers hold it

| Level | An ack means | Loss window |
| --- | --- | --- |
| `Leader` | A durable stream: the shard's leader has written it to its log under the fsync policy. On an in-memory stream, the leader has queued it unless `FELIX_ACK_ON_COMMIT` is on | Everything no majority held yet, at **any** failover (see below); on an in-memory stream, also a record still queued when the leader crashes or its lease runs out |
| `Quorum` | A majority of the replica set, leader included, has it durably | None within the replica set |

`Quorum` waits. A publish is not acknowledged until the leader can show a
majority holds the record. There is no up-front refusal: with no majority
reachable it waits up to `FELIX_PUBLISH_QUORUM_TIMEOUT_MS` (5 s by default),
then fails with `quorum_timeout`, an error that says this broker cannot vouch
for the write rather than one that claims it failed.

> `a_quorum_publish_without_a_majority_is_refused`: freeze every follower and
> the publish fails rather than being acknowledged.
> `a_frozen_follower_does_not_block_a_quorum`: losing a *minority* does not
> stop it, which is the case `Quorum` exists to tolerate.
> `a_quorum_acknowledged_record_survives_its_leader`: the acknowledged record
> is readable after the acknowledging broker is killed.
> `a_fault_campaign_keeps_quorum_histories_valid`: the same holds for every
> record acknowledged during a randomized run of kills, pauses and partitions,
> checked with the [history checker](history-checker.md).

**A durable stream acknowledges after its write whatever `FELIX_ACK_ON_COMMIT` says.**
Committed means written to the stream's log and covered by its fsync policy.
Under the default, `periodic` at 250 ms, the bytes are in the log file when the
ack is sent, so they survive a broker crash; a machine crash or power loss can
lose the last interval, and `FELIX_DURABLE_FSYNC_MODE=on_commit` flushes to the
device first. An in-memory stream acknowledges when the publish is queued, and
has nothing to commit.

**On an in-memory stream without `FELIX_ACK_ON_COMMIT` (or with `ack_on_commit:
false`), an ack is sent when the publish is queued, before it is written.** A read right after the
ack may not see the record yet. The record is lost if the leader crashes before the
write, or if its lease lapses while the record waits in the queue. The worker
refuses that write, and has to: another broker may lead the shard by then, and
writing it late is the split brain the lease exists to prevent. To narrow the
window, a publish admitted with less lease left than the publish queue wait
plus the ack wait (capped at half the lease) waits for its write instead of
being acknowledged on enqueue, so a lapse reaches the client as
`shard_unavailable`. A process pause that starts after the ack and outlasts the
lease still loses the record; each such loss is counted in
`felix_broker_acked_publishes_dropped_total` and logged. For an ack that means
the record is written, use a durable stream.

> `a_publish_admitted_near_lease_expiry_waits_for_the_write`,
> `a_batch_admitted_near_lease_expiry_waits_for_the_write`,
> `an_acked_publish_the_lease_strands_is_counted`.

An ack on accept does not make the record readable yet. A history read, a
subscriber's replay or a consumer-group poll sent right after it can come back
without the record, because nothing reads a record before it is written. A
durable stream's ack is sent after the write and has no such gap, for
a consumer-group poll as for a read ("What a reader sees of a `Quorum` stream"
below). A client of an in-memory stream can ask for commit acks on its own
connections (`ClientConfig::ack_on_commit`).

A commit-acked publish, which is a durable stream's by default, waits for room
when the ingress queue is full instead of being refused at once, up to
`publish_queue_wait_timeout_ms`. The publish waits
off the connection's read loop, so publishes behind it to shards with room go
on; a stream stops reading only once it has 1024 publishes waiting or its byte
budget is spent (#1416). A
stream with more than 1024 answers owed refuses the next acked publish with a
retryable `overloaded` (`publish queue full`) before queueing it, so a retry
cannot write it twice.

It opens at any failover, not only when the leader's disk is lost. The group
elects another member, and the records the old leader had acknowledged that no
majority held are an uncommitted tail of its log. When it rejoins as a follower,
the new leader's log replaces that tail. The disk surviving does not save them.

Under `Quorum` the cut never reaches an acknowledged record: a record a
majority has written in the leader's term survives a change of leader
(`docs/per-shard-raft.md`, "Acknowledging a write").

A majority is of the replica set, leader included: a set of three needs two, a
set of five needs three, and a set of one needs one, which is why
`replication_factor: 1` costs nothing.

## Failover

Each durable shard is a Raft group, and its leader is whichever member the group
elected. A new leader holds every committed entry (Raft's leader completeness),
and an acknowledged write is a committed one under `Quorum`, so a failover keeps
every `Quorum` acknowledgement. Under `Leader` a write is acknowledged once the
leader has it, before it is committed, so a leader lost with records no follower
has yet loses them: the survivors keep a prefix of what was acknowledged. This
happens when the leader's broker crashes, the process or the machine, and the
others elect a new leader, which takes 1 to 2 seconds. The records are lost even
if the broker restarts. 0.7.3 could keep them if the broker was back before it
was replaced, about 15 seconds by default: all of them after a process crash on
Linux, and after a machine crash those already on disk, if every follower was
behind that point ([#3103](https://github.com/GetFelix/felix/issues/3103)). The
control plane does not take part in the election.

> `a_followers_subscriber_keeps_every_acknowledged_record_when_the_leader_dies`,
> `a_leader_stream_lost_with_its_leader_keeps_a_prefix_of_what_was_acknowledged`
> and `a_leader_lost_with_the_control_plane_down_loses_nothing_acknowledged`.

> `the_promoted_leader_is_one_of_the_replicas` and
> `a_shard_with_no_caught_up_replica_does_not_fail_over_to_an_empty_broker`: a
> shard with no qualifying replica is left unavailable rather than served empty.

**A durable shard with no replicas waits for its broker.** With
`replication_factor: 1`, the default, the leader holds the only copy, so there
is no other member to elect. The shard stays assigned to the lost broker and
unavailable until that broker comes back, when it serves the shard again with
every record it held. Only an operator can give the records up:
`POST /v1/placement/abandon/...` (`felixctl placement abandon`) places
the shard afresh on another broker, which starts from an empty log. An
in-memory stream has no log to wait for and is placed again straight away.
Whatever its replication factor, its records and its consumer groups'
committed positions stay on the leader, in memory, so after a failover the
stream starts empty and each group resumes with no committed position.

> `an_unreplicated_durable_shard_waits_for_its_owner` and
> `an_operator_can_abandon_the_log_of_a_shard_whose_owner_is_gone`.
> `failover_completes_within_the_configured_bound`.
> `records_survive_repeated_failovers`: two failovers in a row.

**A leader that was frozen past its lease and then resumed cannot acknowledge a
write the cluster has lost.** It wakes still believing it leads; the lease and
the generation are what stop it.

Every write path asks the shard's Raft group, not a broker lease. A member
that is not the leader, or that knows no leader yet, answers a forwarded
publish, a cache put or delete, a counter add and a consumer-group ack, nack or
dead-letter change with `shard_unavailable` (reason `not_ready`, retryable):
nothing was written. So is a write the leader's own lease refused before
appending it. A member that knows the leader forwards the publish, cache
and counter operations to it, and answers group operations with `not_leader`. A
Kafka produce answers `NOT_LEADER_OR_FOLLOWER`. A write that was appended and
then lost leadership while it waited for its majority is answered
`leadership_lost`, and one that waited too long `quorum_timeout`. Neither is
acknowledged, and the client cannot tell whether the write landed.

> `a_cache_write_refused_on_a_lapsed_lease_is_not_appended`,
> `a_raft_cache_member_that_does_not_lead_refuses_reads_and_writes`,
> `a_raft_member_that_does_not_lead_refuses_group_operations`.

**A cut-off leader stops acknowledging before it is replaced.** A leader cut
off from its peers stops serving once its leader lease runs out, which is before
a new leader can be elected. A `Quorum` stream loses nothing it acknowledged. A
`Leader` stream loses what the old leader answered on its lease and no majority
held.

> `a_cut_off_leader_acknowledges_nothing_the_group_loses_after_its_lease`.

> `a_resumed_leader_does_not_acknowledge_writes_the_cluster_loses`.

That holds for acknowledgements sent after it resumes. A `Leader` publish it
acknowledged on enqueue before the freeze, and had not yet written, is lost;
see "Consistency" above.

The lease depends on bounded process suspension, not on synchronised clocks:
each broker measures elapsed time on its own monotonic clock and gives up a
quarter of the lease as margin, and the control plane hands a silent broker's
shards on only a further quarter past the expiry, measured on its own
monotonic clock as well as the store's. See "Where the guarantees stop" below.

## Conditional writes

`publish_if` appends a batch only if it would start at exactly the offset the
writer expects, the shard's next. `commit` takes the same `expected_offset`.
Both are negotiated as `FEATURE_PUBLISH_CONDITIONAL`.

**Of two writers expecting the same offset, exactly one is written.** The
check is made where the log assigns offsets, under the lock that assigns
them, so no other append can land between the check and the claim.

> `of_writers_racing_at_one_offset_exactly_one_wins`,
> `one_of_many_appends_at_the_same_offset_is_written`,
> `a_conditional_publish_lands_once_and_names_the_tail`.

**A refused write leaves nothing behind.** It writes no record, consumes no
offset and claims no place in the commit order, so the next publish takes the
offset it would have had and waits on nothing. The refusal is
`publish_refused` with `offset_mismatch` and the tail it was checked against.

> `a_refused_publish_leaves_no_record_and_no_gap`,
> `an_append_at_a_stale_offset_writes_and_claims_nothing`,
> `a_commit_at_a_stale_offset_changes_no_state`.

On a stream shard that runs on Raft, the leader sends a `publish_if` to
openraft with a precondition: append it only if the log ends right before
its offset. openraft checks that as it appends, so a refused `publish_if`
appends nothing and consumes no offset there either. The refusal is
answered once the entry the log ended at commits, so its tail never names
an entry a later leader cuts. Exactly one of two writers at one offset
still wins. A conditional batch of several records there is written whole
or not at all. See `docs/per-shard-raft.md`, "Conditional publishes".

> `a_publish_if_to_a_raft_shard_is_written_only_at_its_offset`.

**The tail counts every record.** Plain publishes, commits, and the
generation-start record a new leader writes all move it. After a failover a
writer's expected offset is stale even when nobody else wrote, and the refusal
names the offset to resume from. A writer that still owns the shard re-reads
from its old tail to the new one and carries on.

> `a_generation_start_moves_the_expected_offset`.

**The fence is as strong as leadership.** The check runs on the shard's
leader, against its log. On a `Quorum` stream a leader that has lost its
majority cannot answer, so a write it accepted is not acknowledged. On a
`Leader` stream a deposed leader still inside its lease checks against its own
tail, which may be stale; see "Consistency" above and "Where the guarantees
stop". A write to a broker that does not lead the shard is not forwarded: it
is answered `not_leader`.

**A multi-record `publish_if` is all or nothing to readers.** Each record is
its own Raft entry, and a leader change can commit only a prefix of a batch,
but every reader applies the whole-batch rule: a batch cut short holds no
record, so history reads, delivery, consumer groups and Kafka fetches see a
batch whole or not at all (`docs/per-shard-raft.md`, "Conditional
publishes"). After an error whose outcome is unknown (the connection dropped
after the send, the broker gave up waiting for a majority, the leader was
lost) the batch may or may not be there. A refusal,
a validation error, `offset_mismatch` and `forbidden` wrote nothing. The Rust
client tells the two apart with `felix_client::outcome_unknown`; the bindings
raise their outcome-unknown error for the first kind. After an unknown outcome,
re-read from the expected offset to see whether it landed. A lost `commit`
answer is reported the same way, as an unknown outcome.

**A lost answer cannot be retried blindly.** The retry is refused by the write
it repeats, which looks the same as losing to a rival. The writer reads the
shard at its expected offset to see whose batch is there.

`publish_if` is answered outside the publish queue, but it is charged
against the tenant's publish quota and the ingress byte budgets before the
check, as a queued publish is, and refused over quota with the same
retryable `overloaded` answer.

> `a_conditional_publish_over_quota_is_refused_like_a_publish`.

`commit` is charged the same way, as one message whose bytes are the event's
payload plus the keys and values of its state updates. A commit refused for a
quota or a byte budget wrote nothing.

> `a_commits_state_updates_count_toward_the_byte_quota`.
> `a_commit_over_an_ingress_budget_is_refused_and_writes_nothing`.

An in-memory stream has no offsets, so it refuses a conditional write.

## Moves

A durable shard whose leader is alive is moved rather than failed over. Its
leader hands leadership to another member once that member holds the whole
log, and a copy moves to another broker by joining the group as a learner,
catching up, and then replacing one member through a membership change
(`docs/per-shard-raft.md`, "Leaders follow placement" and "The driver"). While
the leader hands over, publishes are refused as retryable and nothing of them
is written, so the client sends them again; every acknowledged record is in
the log exactly once.

An in-memory stream has no log to copy, so its shard is released instead.
The old owner stops taking writes, closes the shard and says so on its next
heartbeat, and only then is the new owner named, which starts empty. Two
brokers never take writes for the shard at once, during a drain, an
operator move or a change of region or role. A move costs about one
heartbeat interval, during which publishes are refused as below. A write still
unanswered two seconds after the old owner closed is refused rather than
acknowledged, though it may already have reached the old owner's
subscribers, so sent again it can reach a subscriber twice.

> `a_drained_owner_whose_feed_lags_is_the_only_one_that_admits` and
> `a_write_unanswered_at_the_close_is_refused_at_its_answer`.

What follows is what a client sees when an in-memory shard changes owner.

- **A publish in the gap is refused and retried.** One that arrives between
  the release and the new owner taking over is refused as `shard_unavailable`
  / `moving` with nothing written. Once the routes name the new owner, the
  client's retry goes there. Consumer-group operations are redirected to the new owner
  once it is named, which `Client`'s group calls (and the Python, TypeScript,
  C and C# clients') follow.
- **Subscriptions follow.** The old owner ends each after the writes in
  flight have fanned out, and sends `shard_moved` naming the new owner. A
  `Client` subscription resumes there at the new owner's tail.

On a durable shard, group state, counters and producer sequences are in the
group's log, so the member that leads next holds them.

> `continuous_publishing_through_a_move_is_never_refused`,
> `a_subscription_follows_its_shard_to_the_new_owner`,
> `a_moved_shard_keeps_its_group_state_and_counters`,
> `a_shard_moved_away_and_back_hands_out_nothing_already_acked`,
> `a_producer_keeps_its_sequence_across_a_planned_move`.

A broker stopped with SIGTERM hands the shards it leads to followers as
planned moves before it exits, for up to `FELIX_SHUTDOWN_HANDOFF_TIMEOUT_MS`
(30 s). Whatever it still leads after that fails over as after a crash, and a
shard it holds the only copy of waits for it to return.

## Routing

A publish and a subscribe make opposite choices, deliberately.

- **A publish to a broker that does not own the shard is forwarded** to the one
  that does, and acknowledged only once the owner has answered.
- **A subscribe to a broker that does not own the shard is redirected**, naming
  the owner. It is never served locally: that would deliver nothing while
  looking exactly like a stream with no traffic.

> `a_publish_to_a_non_owner_is_still_forwarded`,
> `a_subscribe_to_a_non_owner_is_redirected`,
> `a_cluster_client_follows_the_redirect_to_the_owner`.
> `docs/subscribe-routing.md` and `docs/internal-protocol.md` record the two
> decisions.

**A publish may carry a routing key**, and the key decides the shard. A stream
placed with more than one shard therefore spreads across brokers, which is the
mechanism by which one stream scales past a single owner.

> `a_sharded_stream_is_placed_across_brokers`,
> `keys_spread_records_across_shards`,
> `a_keyed_publish_is_forwarded_to_the_shards_owner`.

A publish with **no** key lands on shard 0, which is what every record did
before keys existed and what a single-shard stream does regardless.

> `an_unkeyed_publish_still_lands_on_shard_zero`.

Keyed publishes use the binary encoding, like unkeyed ones. The key rides in the
frame under `FLAG_BINARY_PUBLISH_KEYED` (`0x0040`), negotiated on the handshake.

> `a_keyed_publish_negotiates_the_binary_frame`,
> `an_unacked_keyed_publish_reaches_its_shard`.

## Delivery to subscribers

- **Ordering is per key on a sharded stream, and per stream on a single-shard
  one.** Two records sharing a routing key are ordered with respect to each
  other, because a key always resolves to the same shard and a shard is one log
  on one leader. Two records with different keys may be applied by different
  brokers in either order.

  A durable stream with one shard keeps total order whatever keys are used,
  which is what makes routing keys safe to add to an existing stream: the
  guarantee only weakens when the shard count does the widening.

  An in-memory stream's shard is a memory group, and a write holds the
  group's order from its append until its fanout is done, so every subscriber
  sees the group's log order, on a standalone broker as in a cluster. A write
  that finds no group for its shard is refused with nothing written. A durable
  stream's fanout happens after the commit, on the order the commit settled.

  There is no ordering across streams.

  > `one_key_always_lands_on_one_shard`.
- **A slow subscriber is dropped from, not blocked on.** Each subscriber has a
  bounded queue with an explicit overflow policy, `DropNew` by default. A
  publisher never waits for a subscriber.

  On a broker that follows a Raft shard, a full queue is not a drop yet. A
  follower that lagged hands its subscribers a whole backlog at once, so the
  subscriber whose queue overflows reads the rest from the log at its own
  pace and rejoins live delivery at the tail. No other subscriber waits for
  it. It is dropped, and ends with `subscription_lagged`, only after its
  queue has had no room for 5 s. See "Delivering committed records" in
  [per-shard-raft.md](per-shard-raft.md#delivering-committed-records).

  > `a_follower_catching_up_gives_a_reader_that_keeps_up_every_record`,
  > `a_stuck_subscriber_does_not_delay_another`,
  > `a_subscriber_stuck_past_its_bound_ends_where_it_stopped`.
- **A drop is detectable.** Delivered events on durable streams carry log
  offsets, so a gap in offsets is a drop. A gap that is not is one the
  next event's `skipped_before` covers: offsets that hold no event, such as
  records retention removed or a re-form skipped. On a Raft shard past the
  offset-rule marker a leader change takes no offset, so it leaves no gap;
  a generation-start record below it does, and a client that did not negotiate
  `EVENT_BATCH_SKIPPED` reads that as a drop of one. A gap needs a later event, though, so the broker ends every
  durable-stream subscription at its first drop with `subscription_lagged`,
  naming the offset to resume from. A client cannot keep going past a drop and
  see only a gap. felix-client reports drops in its own queue
  the same way, as a `SubscriptionLagged` error. A lag is reported over a
  shard move, since the move's resume point is past the drop. The connection
  writer's queue for a subscription can also drop a frame, unreported and below
  that offset, so felix-client resumes after the last event it delivered.

  > `a_subscription_ends_at_its_first_drop_and_says_where_to_resume`,
  > `lane_feeder_ends_a_lagged_subscription_with_where_to_resume`,
  > `lane_feeder_reports_a_lag_over_a_shard_move`,
  > `a_lag_after_catch_up_ends_where_the_replay_did`,
  > `a_lagged_shard_resumes_after_its_last_event`,
  > `the_clients_own_drop_ends_the_subscription`.
- **A drop on an in-memory stream ends the subscription.** In-memory events
  carry no offsets, so there is neither a gap to see nor an offset to resume
  from. The broker ends such a subscription at its first drop, by its queue
  or the connection writer's, with `subscription_dropped`, after the events
  queued before the drop and none published after it. felix-client returns it
  as a `SubscriptionDropped` error and ends the same way when its own queue
  drops an event. A drop is reported over a shard move. Only a client that
  offered `FEATURE_SUBSCRIPTION_DROPPED` is told; for any other the drop goes
  unseen and the subscription carries on. State that has to be exact belongs on
  a durable stream or a log-backed cache, which resume without a gap. See
  [state-sync-design.md](state-sync-design.md).

  > `an_in_memory_subscription_ends_at_its_first_drop`,
  > `an_in_memory_subscription_delivers_nothing_after_the_drop`,
  > `an_in_memory_subscription_carries_on_unless_it_ends_on_loss`,
  > `lane_feeder_ends_a_lossy_in_memory_subscription_with_subscription_dropped`,
  > `lane_feeder_reports_a_loss_over_a_shard_move`,
  > `a_writer_drop_ends_an_in_memory_subscription_with_subscription_dropped`,
  > `the_clients_own_drop_ends_an_in_memory_subscription`.
- **A subscription can resume.** `Subscribe` takes `latest`, `earliest`, or an
  offset; stored history joins live delivery with no gap.
- **What a reader sees of a `Quorum` stream.** Every reader stops at the
  shard's quorum mark, the committed high-water mark: a record past it can be
  lost at failover and its offset reused by the next leader, and a reader that
  had moved past it would never see the record that replaced it. A consumer
  group and a Kafka consumer read only up to it, and Kafka reports it as the
  high watermark. A subscription gets a batch only once the mark passes it:
  the leader holds the batch back from the replay ring and from fanout until
  then, and releases held batches in offset order. `Latest` and the cursor
  tail are the mark; resumed history waits for it. A leader that stops serving
  the shard drops what it held, and its subscribers resume on the next leader.
  A leader that just took the shard whose log holds records has no mark until
  a majority holds a record of its own generation (on a fleet without
  `generation_start`, until a majority holds anything). A log with nothing in
  it, such as one emptied by retention or a head trim, has its mark at once.
  Until then a `stream_read` or a `Latest`
  subscribe is refused with `shard_unavailable` and reason `not_ready`, which
  is retryable, rather than answered as if the shard were empty: once the shard is
  ready, an empty page means the reader is at the mark.
  A `Leader` stream's readers see everything durable on the leader, as before,
  with no added latency. If a failed flush poisons a `Leader` stream's log,
  its readers stop at the last durable offset from then on: the batch whose
  flush failed was refused, and no reader sees it.
  On Raft every level reads to the commit. Two acks are sent before the
  commit: a `Leader` ack while the leader's lease holds, and a `Quorum` ack on
  a stream that does not fsync on commit, which is sent once a majority has
  written the record. A `stream_read`, a replay from an offset or a Kafka fetch
  sent after any ack given once the record is written still includes it (an
  ack sent on enqueue comes before the write). Before it reads, the member
  waits until every write the leader has acknowledged is committed, and the
  read is refused, retryably, if that takes longer than an election timeout.
  The record is served by a member that has not synced its own copy yet too:
  the commit already needed a majority to hold it. A subscription that starts
  at `Latest` does not wait and gets such a record live once it commits.
  A consumer-group poll matches a read here. A poll sent after either early
  ack makes the same wait and only then takes the commit as its bound, so it
  hands the record out, with `wait_ms` 0 too. It never hands out a record above
  the commit, and it is refused with a retryable error, not answered without
  the record, if the wait outlasts an election timeout.

  > `a_fetch_reads_only_to_the_commit_point`, `latest_is_the_commit_point`,
  > `readers_stop_at_the_durable_offset_once_a_flush_poisons_the_log`,
  > `a_read_shows_a_committed_record_the_member_has_not_synced`,
  > `a_read_after_a_lease_answer_waits_for_that_entry`,
  > `a_read_confirmed_after_a_leader_answer_sees_the_write_or_is_refused`,
  > `a_read_confirmed_after_a_majority_answer_sees_the_write_or_is_refused`,
  > `a_poll_after_a_written_ack_waits_for_the_commit_and_hands_it_out`,
  > `a_poll_after_a_lease_ack_waits_for_the_commit_and_hands_it_out`,
  > `a_poll_on_a_current_tracker_after_a_written_ack_hands_it_out`.
- **Replayed history is never dropped.** The overflow policy governs live
  records only. History below the join's `live_offset` is read off disk for
  that subscriber alone, so there is no publisher to protect: it waits for room
  in the client's queue instead, and a slow reader slows the replay rather than
  losing part of it.
- **A subscription reads one shard.** Shards of a stream can have different
  owners and a subscription is bound to one connection, so reading a whole
  multi-shard stream means one subscription per shard. Offsets are per shard,
  so resuming a multi-shard consumer means carrying one offset per shard.

  `Client::subscribe_sharded` opens one per shard and merges them,
  following each shard's own redirect. It promises **per-shard ordering and
  nothing more**: merging cannot restore an order that never existed. An
  unreachable shard refuses the whole subscription rather than covering three
  shards of four, and a shard whose owner is lost is re-established on its own
  while the others keep delivering.

  > `a_sharded_subscription_receives_every_record`,
  > `an_unreachable_shard_refuses_the_subscription`,
  > `one_shard_failing_over_does_not_stop_the_others`,
  > `a_sharded_subscription_resumes_from_its_per_shard_offsets`.

**Two fields on a stream are declared and not enforced.** The control plane
accepts and stores them, but the broker reads only `durable`, `shards`,
`consistency` and `retention`. On a durable stream, `retention`
(`max_age_seconds`, `max_size_bytes`) applies as set, and a bound left unset
falls back to the broker's `FELIX_DURABLE_RETENTION_*`.

| Field | What actually decides |
| --- | --- |
| `delivery` (`AtMostOnce` / `AtLeastOnce`) | How a client reads: a plain subscription, or a consumer group |
| `kind` (`Stream` / `Queue` / `Cache`) | Nothing. A queue is a way of *reading* a stream, not a kind of stream |

`kind` is the one most likely to mislead. Creating a stream with `kind: Queue`
does not make it a queue and does not stop it being subscribed to normally.
Consumer groups work over any durable stream, and a stream created as `Stream`
serves them just as well. Do not rely on any of the three.

## Clients

A client is told which brokers exist and is redirected to the right one, but the
retry policy is still the application's. `docs/multi-node-client.md` is the
how-to; this is the contract.

- `Client` takes several broker addresses and rebuilds its connection
  from the rest when the one in use fails.
- It asks a broker which other brokers exist and **adds** them to what it will
  try. The configured seeds are never removed, so a wrong or stale answer cannot
  leave a client with fewer ways in than it started with.
- `publish` reconnects but does **not** resend anything that may have landed.
  It sends again only what a broker refused before applying: at once through
  the entry broker when a cached shard owner refused, with the policy's
  backoff when the entry broker did. A shard between leaders (an election, a
  Raft hand-over, a move) refuses that way, so a publish made then waits it
  out instead of failing. A re-sent publish lands after any made meanwhile,
  so concurrent publishes to one shard can land out of the order they were
  called in; awaited one after another they keep it.
  `publish_at_least_once` also resends what may have
  landed, and can therefore duplicate a record. The names are the contract.
- **Retries are bounded by an attempt count and a jittered exponential
  backoff**, and optionally by a deadline across every attempt and sleep. The
  deadline is off by default: one shorter than a single attempt's own timeout
  prevents any retry at all, so a useful value depends on the caller's latency
  budget rather than on a number this library can pick.
- **The backoff is full jitter**: uniform over `[0, ceiling]` rather than the ceiling.
  Every client notices a failover at the same moment, and an unjittered backoff
  sends all of them at the newly elected leader in step.
- **The broker's retry class decides what happens next.** `fatal` is returned
  at once. `outcome_unknown` is returned by `publish` and never re-sent;
  `publish_at_least_once` and the idempotent producer send it again, the first
  because that is what it promises and the second because its sequence makes
  the re-send land once (on a durable stream, whichever broker leads the
  shard by then). `retry` and `redirect` from a cached owner drop that
  owner and go straight to the entry broker, since a fenced or draining owner
  will not start serving the shard again; from the entry broker they back off.
  `retry_after` backs off for at least as long as the broker asked, up to the
  policy's `max_backoff`; a refusal asking for longer is returned to the
  caller with its `retry_after_ms` rather than slept on. Every
  publish kind does this, since these classes say nothing was applied. One
  exception: a plain publish returns `stale_width`, because the batch has to
  be routed again under the stream's new width.

  **"Not found" is retried, for 5 s from the first one.** A broker learns its
  streams from the control plane and opens a shard only once it is given one,
  so a broker named leader a moment ago can report the stream it is about to
  serve as missing. Being named leader and being ready to serve are different moments;
  past a couple of control-plane syncs, the stream really is missing.

  A broker that predates error codes sends prose, and then only a credential
  failure and an offset retention has passed are terminal. Everything else is
  retried, *including errors nobody has classified*, because a wasted attempt
  is a cheaper mistake than a lost operation.

> `a_forbidden_publish_fails_fast_instead_of_retrying`,
> `a_fenced_owner_is_forgotten_and_the_publish_rerouted`,
> `an_outcome_unknown_publish_is_surfaced`,
> `a_publish_refused_during_a_hand_over_is_sent_again`,
> `an_outcome_in_doubt_is_returned_after_one_attempt`,
> `not_found_stops_being_retried_after_its_grace`,
> `a_client_given_one_seed_learns_the_other_brokers`,
> `the_configured_seed_is_never_dropped`,
> `a_client_given_one_seed_survives_losing_it`,
> `a_publisher_survives_losing_its_broker`,
> `records_published_across_a_failover_are_all_readable`.

## Cache

- **Scope:** `(tenant_id, namespace, cache, key)`.
- **Storage:** a cache is a log. A write appends a record; a read consults an
  in-memory index of key → offset and reads the log. See `docs/cache-on-log.md`.
- **Durability:** entries survive a restart when the broker runs with
  `FELIX_DURABLE_STORAGE_DIR`. Without one the cache is in memory and is lost,
  because there is nowhere to write a log.
- **TTL:** lazy on access, against an absolute expiry time, so an expiry that
  passes while the process is down is still an expiry.
- **Reclamation:** compaction copies the live set forward and drops superseded
  and expired records, without ever rewriting a record in place. It runs in the
  background, so no write waits for it.

> `a_cache_survives_a_restart`, `an_expiry_survives_a_restart`,
> `a_later_write_wins`, `compaction_reclaims_overwritten_records`.

**Cache operations are routed to the key's owner** (#278). A key hashes to a
shard, that shard has exactly one leader, and a broker that receives an
operation for a key it does not own forwards it there rather than serving a
second copy. A value written through any broker is readable through every other,
and two brokers cannot both accept a write for one key.

An operation this broker cannot route is refused, and a read it cannot route is
an error rather than a miss, because reporting a miss would let a client conclude a key
does not exist when it does, on the owner.

> `crates/testing/felix-cluster/tests/caches/cache_routing.rs`, including
> `a_value_written_through_one_broker_is_readable_through_every_other` and
> `two_brokers_writing_one_key_do_not_diverge`.

**A cache's shards are replicated.** A cache shard is a Raft group like a
stream shard, and a value written before the leader's broker dies is readable
from the member elected in its place.

> `crates/testing/felix-cluster/tests/caches/cache_failover.rs::a_cache_value_survives_the_loss_of_its_owner`.

**A key or prefix can be watched** (#348). `cache_watch` (negotiated as
`FEATURE_CACHE_WATCH`, and offered only by a log-backed cache) delivers each
applied write in the shard's write order with its log offset: a put with its
value, a delete as a change with none. Resume by offset replays from the log
and joins live delivery with no gap and no duplicate, by the same
register-before-read discipline a stream resume uses. An offset compaction has
collapsed is answered with a marked snapshot of current values, never a silent
gap; a watch that falls behind is ended with `cache_watch_lagged` naming the
first missed offset, because a filtered watch's offsets are sparse and a drop
could not otherwise be seen. TTL expiry appends nothing and so delivers
nothing. See `docs/cache-on-log.md` and `docs/protocol.md`.

> `services/felix-broker-service/tests/cache_watch.rs`, including
> `a_key_watch_sees_its_key_and_no_others`,
> `a_resumed_watch_is_gapless_under_concurrent_writes` and
> `a_watch_from_a_compacted_offset_resnapshots`;
> `crates/server/felix-broker/src/cache/watch/tests.rs::overflow_ends_the_watch_and_names_the_first_missed_offset`.

**A watch can start from current state** (#349). A `retained` watch delivers
each matching key's current value first, at the offset of the write that
produced it, then live changes: MQTT's retained message, and the join
primitive state-sync applications need. `retained_count` in the confirmation
makes joining an empty key a definite zero rather than silence. Negotiated as
`FEATURE_CACHE_WATCH_RETAINED`, a bit of its own so an older watch-capable
broker is never asked for state it would silently not deliver. Survives
failover: the newly elected leader serves the retained value, and the watch is
live on it.

> `services/felix-broker-service/tests/cache_watch.rs`, including
> `a_retained_watch_delivers_current_state_then_live_under_concurrent_writes`,
> `a_retained_watch_on_an_empty_key_reports_no_value` and
> `a_retained_value_survives_a_restart`;
> `crates/testing/felix-cluster/tests/caches/cache_failover.rs::a_retained_watch_survives_the_loss_of_the_owner`.

**A counter folds deltas into a durable sum** (#350). `counter_add` /
`counter_get`, negotiated as `FEATURE_COUNTERS` and offered only with durable
storage. Scoped and routed exactly as a cache key (same scope, same shard,
same owner, same forwarding) but stored beside the cache, so a counter and a
cache value sharing a key are unrelated. Each add answers with the sum
including itself; never-written is distinct from zero. The sum survives
restart, compaction (checkpoints, offsets never renumbered), and leader
failover, where the newly elected leader holds the sum from its group's log
and keeps counting. **At least once**: a retried add after a lost
acknowledgement double-counts, since deltas carry no dedupe identity, and
`docs/projections.md` records the decision.

> `services/felix-broker-service/tests/counters.rs`, including
> `an_add_answers_with_the_sum_including_it` and
> `a_counter_survives_a_restart`;
> `crates/server/felix-storage/src/counter_log/tests.rs::compaction_moves_neither_the_sum_nor_the_offsets`;
> `crates/testing/felix-cluster/tests/caches/cache_failover.rs::a_counter_survives_the_loss_of_its_owner`.

A cache declares a consistency level, `Quorum` unless named, and it does not
change when a write is acknowledged: at either level a put, delete or counter add
is acknowledged once a majority of the shard's copies has committed it, and
survives the loss of its leader.

> `crates/testing/felix-cluster/tests/caches/cache_failover.rs::a_quorum_acknowledged_cache_write_survives_its_leader`
> and `a_quorum_cache_write_without_a_majority_is_refused`.

Counter updates on a `Quorum` cache are acknowledged the same way: the
counter log is its own Raft log, and an update is answered once a majority
holds it. Reads of a `Quorum` cache (get, counter get, watch) hand out nothing
past the commit index. A get or counter get first takes a read-index round
(`confirm_read`): a majority confirms this broker still leads, the broker
applies the read index, and only then takes its value, so a leader cut off
from its replicas refuses the read (`leadership_lost`, retryable) and one cut
off only from the control plane keeps serving. No clock is involved. A cache
watch that resumes from an offset past the log's end takes the same round
before it decides the offset was never given out. An in-memory shard, a
memory group's, checks the broker's control-plane lease on a read instead,
and ends its subscriptions and watches when the lease lapses.

> `crates/testing/felix-cluster/tests/failures/lease_free_reads.rs::a_cut_off_leader_cannot_serve_a_quorum_read_once_a_new_leader_took_writes`,
> and `quorum_reads_continue_while_the_control_plane_is_partitioned`.

## Authorization

Enforced, contrary to what this document said for a long time. Tenant-scoped
tokens are verified at the broker, and publish, subscribe and cache operations
each check a permission. A forwarded publish is authorized at both the ingress
broker and the owner, so routing does not launder a credential.

> `crates/testing/felix-cluster/src/scenarios.rs`, including
> `unauthorized_publish_is_refused` across both ingress paths.

Per-tenant publish quotas are enforced per broker, when configured
(`FELIX_TENANT_PUBLISH_*`): a token bucket per tenant for bytes and messages,
checked before a publish is queued. A publish over quota is refused
`overloaded` with the wait until the bucket has room in `retry_after_ms`;
nothing is queued. The client waits it out if it is no longer than its
policy's `max_backoff`, and otherwise returns the refusal. There are no quotas on subscriptions,
cache use or storage, and the rate is set per broker by environment rather
than stored in the control plane.

## Where the guarantees stop

Stated because a guarantee without its failure model is a slogan.

- **The failure model is process loss and partition.** Kill, graceful stop,
  freeze, and severing a broker from its peers while it keeps running are all
  injectable and tested. A partitioned leader keeps heartbeating, so the control
  plane goes on believing it is healthy while it can reach nobody, and it
  cannot acknowledge a `Quorum` publish, because it is not a majority on its own.

  > `a_partitioned_leader_cannot_reach_a_quorum`,
  > `a_healed_partition_restores_the_quorum`,
  > `a_partitioned_leader_still_serves_a_leader_stream`.

- **Clock skew between brokers cannot affect lease safety**, because no lease
  reads a wall clock. Each broker measures its own elapsed time on a monotonic
  clock and gives up a quarter of the lease as margin, so two brokers'
  disagreement about what time it is has nothing to act on. The control plane
  marks a broker down only once its own monotonic clock has seen it silent for
  the expiry timeout and a quarter more (`FELIX_NODE_REGRANT_MARGIN_MS`), so a
  step in the store's wall clock, or an election onto a machine whose clock
  runs ahead, cannot expire it early. The assumption that
  *does* matter is bounded **process suspension**, and that is injectable: a
  broker frozen past its lease and resumed is the test above.

  A broker suspended *between* the commit-time lease check and its write
  reaching disk is a residual window bounded by the margin. The margin is a
  choice rather than a proof, and it is the one clock-shaped assumption left.
- **`Leader` mode rests on the lease; `Quorum` does not.** A `Leader` write
  is acknowledged from the leader's own log while the group's leader lease
  holds (`FELIX_SHARD_RAFT_LEASE_MS`): a majority answered the leader within
  that time, and its followers will not elect another leader for longer than
  that. A write acknowledged on the lease is lost if the leader changes
  before it commits, since the next leader never held it and replaces it. A
  leader suspended past its lease, or whose clock runs slow, can also answer
  one after the lease ran out. A `Quorum` write is acknowledged only once a
  majority has written it in the leader's term, so none of this can lose one
  (`docs/per-shard-raft.md`, "Acknowledging a write"). Choose `Quorum` where
  that matters; `Leader` trades it for latency.

  > `a_leader_stream_refuses_writes_on_a_lapsed_lease`,
  > `a_resumed_leader_does_not_acknowledge_writes_the_cluster_loses`.
- **Idempotent producers, not exactly-once delivery.** A producer that takes an
  id from the broker and numbers its batches can re-send a batch whose
  acknowledgement never arrived and have it land once: the shard's leader
  answers a sequence it already holds rather than appending it. On a durable
  stream the sequences are in the log (each record carries its producer and
  sequence, and is replicated with them), so this holds across a failover, a
  planned move and a restart: whichever broker leads next answers from the
  records it holds. A producer whose batches retention has removed entirely is
  forgotten and told so (`unknown_producer`), which the client reports rather
  than guess. On an in-memory stream the sequences live in the leader's memory
  and last as long as it does. The consumer side is unchanged: a
  subscriber can still see a record twice on redelivery, and there are no
  transactions. See [`docs/protocol.md`](protocol.md), "Idempotent producers".

  > `a_re_sent_batch_lands_once`, `a_non_leader_names_the_leader`, and
  > `a_gap_is_refused_with_the_expected_sequence` in
  > `crates/testing/felix-cluster/tests/clients/idempotent.rs`, on a `Quorum` stream replicated
  > three ways; `racing_re_sends_append_once` in `crates/server/felix-broker` for the
  > two re-sends that arrive at once.
- **No cross-region ordering or routing guarantees.**
- **Cluster metadata is as durable as its store.** Under the embedded Raft group, a member that comes back
  with a wiped volume withholds its vote until it has caught up, so it cannot
  help elect a leader that lacks an acknowledged write
  (`docs/metadata-raft-design.md`, "Rejoining after a lost volume").

  > `the_group_survives_restart_kill_freeze_and_wipe_without_losing_a_write`.
- **A group is bound to the shard the caller names.** Consuming a whole
  multi-shard stream through a group means polling each shard's group
  separately, for the same reason a subscription reads one shard.

  Delivery is by poll rather than push: a consumer takes work when it has
  capacity, and the broker cannot know when that is. A poll can ask the broker
  to wait for work, so an idle consumer costs one open request rather than a
  round trip per attempt. A waiting poll is woken by the things that make work
  available: a commit on the shard, which covers an append and every group
  entry. It also looks again every 100 ms on its own, which is what notices a
  hand-back or a claim lapsing.
  Only the broker leading a shard serves its groups, and ownership is re-checked
  while a poll waits. A shard that moves mid-wait ends the wait rather than
  being served by its former owner.

  **In flight is capped per group.** A group on a shard hands out at most
  `FELIX_GROUP_MAX_IN_FLIGHT` records (default 10,000) that are not yet
  acknowledged, handed back or lapsed. A poll past the cap answers empty and
  is counted in `felix_group_polls_capped_total`; a waiting poll is woken when
  room frees. Without it, one consumer that polls and never answers would pull
  the whole backlog into its claims and leave every other consumer idle until
  they lapsed.

  > `claims_stop_at_the_in_flight_cap`,
  > `a_group_at_its_in_flight_cap_gets_nothing_more`,
  > `a_poll_at_the_cap_is_woken_by_an_ack`,
  > `a_waiting_raft_poll_is_woken_by_a_commit`.

  The rules are fixed. A group's position on a shard is durable, monotonic, and
  survives a restart, except on an in-memory stream, whose group state goes
  with the stream's records. Above that position the broker tracks what has been handed
  out: a record claimed by one consumer is not handed to another while the claim
  stands, a claim that lapses makes the record owed again, and the cursor moves
  only over a contiguous run of acknowledgements and never past a gap, which would
  mark a record finished that nobody finished. Two groups over one shard are
  independent; each sees every record.

  **Retention outranks a group.** A record removed by retention before a group
  reached it is skipped, and the group moves past it. Leaving it owed would
  stall the group for ever on a record that exists nowhere. That is the one case
  where a queue drops work, it is counted rather than silent, and it means a
  retention window shorter than a group is allowed to fall behind loses work.

  The in-flight set is deliberately **not** durable. A leader that dies loses it
  and the group resumes from its cursor, so those records are delivered a second
  time. That is at-least-once, which is what a queue offers regardless;
  persisting it would narrow the redelivery window at the cost of a write per
  delivery and still would not make delivery exactly-once.

  **Group state survives failover whole** (#314, and now the dead letters too).
  A group's cursors and the offsets it gave up on are entries in the shard's
  own Raft log (`crates/server/felix-broker/src/queue/raft.rs`), so the member
  elected next resumes each group where it had reached,
  lists what it had abandoned, and serves an operator's redrive. A redrive is
  itself an entry in that log, answered once it applied, so a record redriven
  before a failover is still owed after it, until a consumer finishes it.

  > `keep_redriven_a_redriven_record_stays_owed_until_finished` and
  > `a_redriven_ack_above_the_tables_cursor_survives_a_change_of_leader` in
  > `crates/server/felix-broker`.

  > `crates/testing/felix-cluster/tests/queues/consumer_groups.rs`, including
  > `a_group_position_survives_a_leader_failover` and
  > `a_dead_letter_survives_a_leader_failover`.
- **Retention is set per stream and unbounded by default.** A stream's
  `retention` bounds each of its shard logs on every broker that holds one, and
  a patch reaches open logs without a restart. A bound the stream leaves unset
  is the broker's `FELIX_DURABLE_RETENTION_BYTES` or
  `FELIX_DURABLE_RETENTION_SECONDS`. With neither set, a log grows until the
  disk is full.
