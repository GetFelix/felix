# The local cluster harness

A three-node Felix cluster on one machine, for integration and failure tests.

```bash
task cluster:status   # start, print membership and ownership, tear down
task cluster:smoke    # publish through a non-owner, receive from the owner
task cluster:up       # start and hold until Ctrl-C
task cluster:test     # the cross-broker integration tests
```

`-- --nodes 5` sets the size. Nothing else is required: no compose file, no
images, no ports to reserve, and no state left behind.

For faults that need many runs or exact timing, the deterministic simulator
runs brokers in one process on virtual time instead; see
[simulation.md](simulation.md).

## Peer certificates

Every cluster the harness starts runs under broker-to-broker mTLS. It issues
one CA per cluster under the data root (`pki/ca.pem`, `pki/ca.key.pem`) and one
certificate per broker, issued to the broker's node id, and passes the three
paths as `FELIX_INTERNAL_TLS_CERT`, `FELIX_INTERNAL_TLS_KEY` and
`FELIX_INTERNAL_TLS_CA`. A broker spawned again keeps its identity: its
certificate is re-issued from the same CA. So what the failover, reconnect and
partition tests prove, they prove of the authenticated transport, not of a
mode no deployment should run.

## Driving it by hand

`up` writes a session file (the broker addresses and a credential) so a second
terminal has something to attach to. The other commands find it themselves.

```bash
# window 1
task cluster:up

# window 2
task -s cluster:subscribe -- orders

# window 3
task -s cluster:publish -- orders hello
```

```text
# window 2
subscribing to orders on broker-2 (owner)
[broker-2] offset      1  hello

# window 3
published "hello" to orders via broker-0 → forwarded to broker-2 → acknowledged
```

The stream and the payload are named on both sides deliberately. Two terminals
side by side have nothing else linking what was published to what arrived, and a
demo that does not show that linkage is not showing anything.

`-s` keeps Task from echoing its own `cargo run` line above every result.

A subscriber can sit idle indefinitely. That is worth stating because it was not
always true: QUIC closes a connection that has been idle for `max_idle_timeout`,
and a subscription to a quiet stream sends nothing in either direction, so
without a keep-alive the connection died at the idle timeout and took the
subscription with it. The transport now sends keep-alives by default.

That second line is the whole point of a cluster, and it is why the commands say
which broker they went through. A single broker produces the same records; only
the routing differs, so the routing is what the output shows.

`publish` defaults to a broker that does **not** own the shard, because that is
the path a single-node deployment cannot demonstrate. `--via broker-2` (the
owner) prints `written locally, no hop` instead.

The stream is required, not defaulted: a demo where the stream is implicit does
not show that the publisher and the subscriber are talking about the same one.

`subscribe` defaults to the owner, because the owner is the only broker that
serves a subscription today. `--on` a different broker is allowed and says
plainly that nothing will arrive; [subscribe routing](subscribe-routing.md)
covers how a subscribe reaches the owner.

A burst, for filling a subscriber's panel:

```bash
task cluster:burst                      # 30 messages, in order
COUNT=60 GAP=0.2 task cluster:burst     # slower, readable on camera
PARALLEL=10 task cluster:burst          # concurrent, and visibly reordered
```

It spreads messages across every broker, asking the cluster which ones exist so
it keeps working with `--nodes 5`.

**Ordering is worth understanding before demonstrating anything with it.** At
`PARALLEL=1` records arrive in the order they were sent. Above that they do not,
and that is correct rather than a defect: concurrent publishes through different
brokers have no defined relative order, and the owner assigns offsets in the
order it commits them. Felix orders a publisher's own sequence, not a race
between three of them. Measured at `PARALLEL=10`, all 30 records arrive and the
order interleaves.

`task cluster:owners` prints who leads what, which is worth having on screen
before publishing: the owner is chosen by rendezvous hash, so it differs between
runs.

Two clusters share one session file, so a second `up` takes it over and warns
that it has. Whichever stops first leaves the file alone unless it still
describes that cluster. Otherwise stopping the second would leave the first
running and unreachable, holding its ports with no way to address it.

The session file holds a bearer token. It is written owner-only into the temp
directory and removed on teardown; the cluster it opens is loopback-only with dev
certificates, and disappears with the process.

## What is real, and what is not

**Brokers are real processes.** Each gets its own client-facing QUIC port,
internal peer port, metrics port, node identity, credential, and data directory.
They register with the control plane, forward to each other over the internal
transport, and stopping one is a real process exit.

**The control plane runs in the harness process.** Not for convenience: a broker
needs a credential, and the only way to obtain one today is an OIDC token
exchange against a real identity provider. Holding the store in process lets the
harness mint node and client tokens against the tenant's signing keys, which is
what `services/felix-broker-service/tests/membership_lifecycle.rs` already does for the same
reason.

The consequence, stated plainly: the control plane's router, store, placement,
and HTTP contract are all exercised; its `main`, its own configuration, and its
shutdown are not. A harness that ran it as a process would need a fake IdP, or a
way to issue a first credential without one. The latter is worth having on its
own, and would let this become a fully out-of-process cluster.

In process, it still gets its own runtime: two worker threads that nothing else
schedules on. A broker keeps its leases only while heartbeats come back within
a few hundred milliseconds (expiry is 1 s). A test's runtime is often
single-threaded and also drives every client the test opens, so a control plane
sharing it could answer late under load and lapse a lease the test never meant
to touch. Shutting the control plane down stops that runtime and waits for its
threads; dropping it instead stops the runtime without blocking.

## Waiting

Nothing here sleeps for a fixed duration and hopes. Start-up returns only once:

1. every broker answers `/ready` (a broker that exits first, for instance on a
   port something else took, is started again with new ports),
2. the control plane considers every broker placeable (a broker that exits
   now fails start-up at once with its log, since it had reported ready),
3. every shard has a leader (placement is *stepped*, not waited for, so it does
   not depend on a reconcile timer),
4. **a publish succeeds**,
5. every broker routes each stream at its full width,
6. placement has settled, with no move under way, and
7. every replicated shard's leader has reported a caught-up replica at the
   shard's current generation.

The last one is what makes a started cluster one a test can fail over. A leader
killed before its first report leaves its shard with nothing placement will
promote, which is by design (see "Replica reports" in
`replication-design.md`), so a test that kills a leader straight after start-up
would otherwise be racing the first report.

The publish is the only honest check for the gap between "assigned" and
"servable": a broker can hold an assignment it has not finished opening, no
control-plane state distinguishes the two, and a publish in that window is
refused. The probe deliberately publishes through an arbitrary broker rather
than the owner, so the routing path is covered by start-up itself.

A wait that times out says what it was still waiting for.

### Budgets, and where they are wrong

The deadlines are wall-clock constants chosen against a developer machine, and
what they wait for is almost always setup (a leader elected, a replica caught
up) rather than the thing under test. On a shared CI runner, and especially
under coverage instrumentation, that setup takes longer for reasons that say
nothing about the code, and the failure then reports as the semantic having
broken. That has cost real investigation more than once.

`FELIX_TEST_TIMEOUT_SCALE` multiplies every deadline in `wait::until`, and the
wait for each broker's `/ready` at start and restart. Unset means 1, so a developer's run is unchanged and still fails fast on a genuine
hang; CI sets `3` and the coverage job `5`. Raising the constants instead would
have bought the same green at the cost of never noticing a hang on the machines
that are fast enough to.

`FELIX_BROKER_WRAPPER` is a space-separated command prefix the harness starts every broker under (for example `valgrind --tool=callgrind`). The wrapper must exec the broker, so the child's pid is the broker's.

It does not apply to a wait that *is* the subject. `losing_quorum_fails_writes_loudly_not_silently`
waits on a leader noticing it has not heard a quorum, and widening that would
only make the test slower at noticing nothing; it is serialised instead.

## Two tokens

The harness mints two credentials, and they are not interchangeable:

- A **client token** carrying only `stream.publish` and `stream.subscribe`,
  presented to brokers over QUIC.
- An **admin token** carrying tenant, namespace, and `node.view:cluster:*`,
  presented to the control plane's HTTP API.

A broker validates every action in a token it is given and rejects the whole
token if one is not a client-facing action, so a single credential carrying
`node.view` cannot publish at all.

Every token lives one hour, and none is kept: `Cluster::client_token()`,
`admin_token()` and the rest mint a fresh one on each call, from the
`Credentials` the cluster holds. Each broker's node token sits in a file that
the harness rewrites every half hour, and the broker picks up the new one
through its `FELIX_NODE_TOKEN_FILE` watch. `up` rewrites the session file on the
same schedule, so a token copied out of it is good for at least half an hour.
A cluster held longer than an hour keeps working, teardown included.

## Faults

`stop_node` kills a broker and waits until the control plane no longer considers
it placeable, which is the primitive a failure test needs. Without it, every
such test races the expiry sweep. Liveness windows are tuned short (a 1s expiry
timeout) because every process is local, so a stopped broker is observable in
about a second.

`restart_control_plane` takes the control plane down for a given time and
brings it back on the same address over the same store, so brokers see a
restart: cut connections, failed requests, and a fresh expiry sweep facing
heartbeat stamps as old as the outage. `crash_control_plane` and
`recover_control_plane` do the same in two steps, so a test can act while it
is down. If `run_placement` was running, it runs again after either restart.
`stop_control_plane` stops it for good.

`start_node_unready` starts a stopped broker and returns at once, without
waiting for it to be ready, and it works while the control plane is crashed.
A broker started then waits for the control plane before it opens its
storage. `await_node_ready` waits for it once the control plane is back.

`pause_control_plane` and `resume_control_plane` freeze the control plane in
place, the way `SIGSTOP` freezes a process. It runs in the test process, so
the harness holds every worker thread of its runtime instead of sending a
signal. Its port still takes connections and requests, and nothing answers
them, so a broker's request waits out its own timeout rather than failing at
once as it does against a crashed control plane. No sweep or placement runs
until it resumes.

`kill_node` kills without waiting for the control plane to react. A test
measuring how long failover takes has to start its clock at the kill, not after
the cluster has already responded to it.

`pause_node` and `resume_node` suspend and resume a broker with `SIGSTOP` and
`SIGCONT`. This is the fault a kill cannot produce: the process stays alive,
keeps every lease and connection it holds, and answers nothing. It is what the
commit-boundary lease check exists for: a broker suspended past its lease
expiry has to refuse the write it was in the middle of when it wakes, rather
than committing to a shard someone else now leads. Unix only; there is no
equivalent elsewhere that leaves the process holding its state, and a test that
quietly did something weaker would be worse than one that does not run.

`crates/testing/felix-cluster/tests/failures/faults.rs` asserts each fault is the fault it
claims (a paused broker stops answering *and* stays alive, a resumed one comes
back, a kill returns immediately), because a scenario built on a fault that is
really something else passes for the wrong reason. It also pins that teardown
reclaims a suspended broker, so a test panicking mid-fault fails on its own
rather than wedging the suite.

`drain_node` marks a broker draining through the same endpoint an operator
uses, and `drain_until_empty` steps placement until it leads nothing. A move
is three assignment writes with a catch-up between the first two, so a single
`place_shards` does not finish one. `undrain_node` puts it back. `add_node`
starts one more broker against the running control plane and waits until it
is placeable, which is the join half of a rebalance. `shard_successors` reads
each shard's staged destination, for a test that wants to kill it mid-move.

`partition_node` and `heal_partitions` cut a broker off from every other
broker, both ways, while it keeps running and heartbeating. They work through
the broker's test-only partition file (`FELIX_PEER_PARTITION_FILE`), so a
severed request fails at once rather than timing out.

Only debug brokers and brokers built with felix-broker-service's
`fault-injection` feature read that file. A release broker has no partition
code and ignores the variable. Every harness build in `Taskfile.yml` and CI
passes `--features fault-injection`, so an optimised harness run keeps it too.
Before writing a partition, the harness checks that the broker binary carries
the partition code, and fails the test if it does not. A partition test can
therefore never pass against a broker that severed nothing.

### The fault API

Every fault above, and the ones below, is also a value. `Cluster::inject`
applies one and returns once it is in effect, `Cluster::heal` undoes it, and
`Cluster::heal_all` undoes everything still injected, newest first. Faults of
different families compose, which is the point: a scenario is built from
several.

```rust
let cluster = Cluster::start(ClusterConfig { proxy_links: true, ..Default::default() }).await?;
for follower in &followers {
    cluster
        .inject(&Fault::Drop { from: Endpoint::node(&leader), to: Endpoint::node(follower) })
        .await?;
}
cluster
    .inject(&Fault::Clock { process: Endpoint::node(&leader), fault: ClockFault::Rate(2.0) })
    .await?;
// ...
cluster.heal_all().await?;
```

| Fault | What the process sees | How |
| --- | --- | --- |
| `Drop { from, to }` | Traffic one way lost, the other way untouched | Harness proxy; needs `proxy_links` |
| `Delay { from, to, by }` | Traffic one way late by `by` | Harness proxy; needs `proxy_links` |
| `Refuse { node, peers }` | `node`'s own requests to `peers` fail at once | Partition file |
| `Suspend { node }` | `SIGSTOP`: alive, silent, holding its lease | Signal |
| `Clock { process, fault }` | Time stepped (`StepMillis`, forward only on a broker) or running at a `Rate` | Clock fault file |
| `Fsync { node, fault }` | Flushes slow (`Delay`), failing with `EIO` (`Fail`), or failing once: the next flush of any file (`FailOnce`), the next segment flush (`SegmentFailOnce`) or the next mark flush (`MarkFailOnce`) | Storage fault file |
| `Write { node, fault }` | Segment and Raft mark writes failing with `ENOSPC` (`NoSpace`) or `EIO` (`Io`), or failing once with `EIO`: the next write of either kind (`IoOnce`), the next segment append (`SegmentIoOnce`) or the next mark write (`MarkIoOnce`) | Storage fault file |
| `WithholdVoter { to, voter }` | A Raft leader sends `to` no membership entry with `voter` among its voters, and no entry after one | Withhold file |

An endpoint is a broker (`Endpoint::node(id)`) or the control plane. A fault
naming a broker the cluster does not have, or a link fault on a cluster
started without proxies, is an error rather than a no-op.

The partition, clock and storage faults are files the broker re-reads while
it runs. The harness replaces such a file by rename, so the broker reads the
old contents or the new ones. Written in place, the file is empty for a
moment, and an empty partition file severs nothing: a leader cut off from the
group could hear the newer term in that moment, and a test of the cut would
then be testing something else.

`Suspend` signals the broker's process alone. Brokers start no children, so
that is the whole of it, and they stay in the harness's process group so a
Ctrl-C of the test still reaches them.

`crates/testing/felix-cluster/tests/failures/` has one module per family
(`links`, `clocks`, `fsync`, `writes`, and `faults` for suspend and
composition). Each
test checks the fault took effect before anything else and heals it; each
fails when `inject` is stubbed to do nothing.

#### Links

With `ClusterConfig::proxy_links`, every broker-to-broker and
broker-to-control-plane link runs through proxies the harness owns, without
any change to the broker. A broker learns its peers' addresses from the
catalog, which holds whatever each advertised, so each broker advertises a UDP
proxy in front of its internal listener; and it reaches the control plane at
the URL it is given, so each is given its own TCP proxy. Client traffic and the
harness's own HTTP calls do not go through them. The proxies run on their own
runtime thread, so a test that blocks its own runtime does not stall the
cluster's network.

The peer proxy relays QUIC datagrams one at a time, with a session per source
so replies find their way back, and drops or holds each datagram by the rule
for its direction. Which broker a datagram came from is not on the wire (the
node id is inside the TLS handshake), so the proxy asks the OS which of the
harness's broker processes holds the source port: `/proc` on Linux, `lsof`
elsewhere. A datagram whose sender it cannot find is delivered, since
guessing would fault a link the test never named, but it is counted and
logged: `Cluster::unattributed_datagrams` should be zero in a test that relies
on a link fault holding, and healing a link fault warns when it is not.

The proxy's sockets are sized to forward the largest datagram a broker sends.
Brokers treat loopback as a path with a guaranteed 16 KB MTU and never fall
back to smaller packets, while macOS refuses a UDP send larger than the
socket's send buffer (9216 bytes by default). A proxy on default buffers
therefore lost every full-size datagram without a fault being injected, and a
request too large for one small packet, such as a leader's catch-up batch
after a restart, never arrived. A send the proxy cannot make is logged.

The control-plane proxy is per broker, so the port says whose connection it
is. A dropped direction is a black hole: bytes are accepted and never arrive,
and the sender learns nothing until its own timeout, as on a real partition. A
connection that lost bytes cannot carry a valid stream again, so it is closed
when the link heals and the broker reconnects.

Dropping only the control plane's replies to one broker is the asymmetric case
worth having: the control plane hears every heartbeat and keeps the broker
live, while the broker hears nothing back and lets its lease lapse.

#### Clocks

Brokers and the control plane read lease and expiry time through
`felix_common::clock`: a broker's lease clock (`CLOCK_BOOTTIME`), and the
control plane's wall clock, which stamps heartbeats and sets the expiry
threshold. With `FELIX_CLOCK_FAULT_FILE` set, a process re-reads that file at
most every 50 ms and skews both readings by it:

```text
offset_ms=-2500   # added to every reading; changing it is a step
rate=2.0          # how fast the clock runs from the moment it is seen
```

Missing or empty is the true clock. The control plane runs in the harness
process, whose environment the harness does not own, so it follows its file
through `felix_common::clock::fault::follow` instead, from the first clock
fault a test aims at it. That skews the whole test process, which is safe only
because cluster tests are `#[serial]`.

The fault seam is compiled into debug builds and builds with felix-common's
`fault-injection` feature. A plain release build has no such module: it reads
the real clocks directly and ignores `FELIX_CLOCK_FAULT_FILE`. The brokers the
harness starts are debug builds or built with `--features fault-injection`; to
skew the in-process control plane from an
optimised test build, enable felix-cluster's `fault-injection` feature, or a
control-plane clock fault is an error.

A broker's lease clock is `CLOCK_BOOTTIME`, which never goes backwards, so the
harness only lets it run forward: `inject` refuses a negative `StepMillis` on
a broker, and healing a broker's clock fault keeps what the fault already did.
A healed `Rate` goes back to 1x with its drift kept; a healed forward step
stays taken. A stepped-back lease clock would stretch the broker's lease and
report unsafety no real machine can produce. The control plane's wall clock
can be stepped either way, and healing it returns it to the true clock at
once, which is itself a step.

Not skewed: tokio's timers, and the control plane's silence watch, which runs
on tokio's monotonic clock on purpose. That watch is why a wall-clock step
forward does not expire a heartbeating broker
(`a_control_plane_clock_stepped_forward_expires_no_live_broker`). A step
*back* leaves every heartbeat stamp in the future, because stamps never move
backwards. The sweep pulls any such stamp back to its clock before judging, so
a broker that dies just after the step goes down one window after it went
silent rather than once real time catches up
(`a_control_plane_clock_stepped_back_still_expires_a_dead_broker`).

#### Disks

With `FELIX_STORAGE_FAULT_FILE` set, a broker's storage re-reads that file on
its next flush once 50 ms have passed since the last reading. Every flush the
storage crate issues goes through the same seam as the power-loss layer, so a
fault reaches segment data, indexes, directory entries and the durable mark
alike:

```text
fsync_delay_ms=300   # each flush waits first
fsync=fail           # every flush fails with EIO; or fail_once for the next one only
fsync_to=segments    # only the flushes that make segment appends durable fail; or marks; any by default
generation=1         # a new value arms fail_once again
```

A failure is reported instead of flushing; the dirty pages are not dropped.
The fault is process-wide: without `fsync_to`, `fail_once` fails whichever
flush on that broker comes next, on any of its logs. A failed Raft mark flush
stops the member, and it opens again once the mark file is rewritten from the
marks it last synced, so its later acknowledgements are sound. A test that
means to fail a log's own flush sets `fsync_to=segments` (`SegmentFailOnce`).

The same file fails segment writes, the one `write` each appended batch
makes, whether the broker leads the log or follows it, and Raft mark writes:

```text
write=enospc         # every segment and mark write fails with ENOSPC; or eio
write=eio_once       # the next such write fails with EIO, later ones succeed
write_to=segments    # only segment appends fail; or marks; any by default
write_generation=1   # a new value arms eio_once again
rewind=fail          # the rewind after a failed write fails too, poisoning the log
write_delay_ms=200   # each segment write waits first, like a throttled write()
```

A failed write lands the first half of its batch and then reports, as a disk
that fills mid-write does, so the test exercises the writer's rewind rather
than a write that did nothing. A failed mark write stops every Raft member
on the broker until the mark file is rewritten, so a test of one failed
append sets `write_to=segments`. Index writes, flushes and the other small
metadata files are not affected. The file is re-read on the next write or flush once
50 ms have passed.

The same file cuts the power, for a broker started with
`FELIX_STORAGE_POWER_LOSS_ROOT` naming its storage directory. That variable
puts the storage under the power-loss model from `io/power_loss.rs` at
startup, so every flush records what it made durable, and starts a thread
that reads the fault file every 20 ms:

```text
power_loss=7                   # seeds which unflushed writes survive
power_loss_into=/path/image    # where to build the tree a reboot would find
```

On it, the broker builds that tree into the directory and kills itself
without releasing the model's lock, so no flush finishes after the image was
taken. Debug brokers on Linux only. `ClusterConfig::power_loss` sets the
variable, and `Cluster::power_off` writes the directive to every broker,
swaps each image in for its storage and leaves the brokers down until
`Cluster::restart_stopped_nodes`. A broker's storage is the `storage`
directory inside its data directory (`BrokerNode::storage_dir`), so the fault
files, logs and certificates beside it are not part of the image.

A killed broker keeps its page cache, so under `Periodic` it restarts under
the same storage id; only a machine crash rotates it (see
`docs/durable-storage.md`, "Storage identity"). The harness starts every
broker with `FELIX_STORAGE_BOOT_ID_FILE` naming `boot-id` in its data
directory. A debug broker takes its boot id from that file when it exists,
and from the machine otherwise. `Cluster::reboot_node` writes a new one for a
stopped broker, so a kill followed by it is a machine crash, and
`Cluster::power_off` writes one for every broker it powers off.

Only debug builds and builds with the storage crate's `fault-injection`
feature compile the hooks in. The fsync and write tests run under
`FELIX_DURABLE_FSYNC_MODE=on_commit` and `FELIX_ACK_ON_COMMIT=true`, since by
default a `Leader` publish is acknowledged once it is queued and so could not
fail on the disk.

> `a_failed_fsync_fails_the_publish` -- a broker whose every fsync fails
> acknowledges nothing.

> `a_retry_after_a_failed_fsync_is_not_trusted` -- after one failed fsync the
> log stays stopped, though the next fsync would succeed.

> `a_quorum_leader_whose_fsync_fails_first_does_not_ack` -- a `Quorum` leader
> whose fsync fails before either follower has synced the record does not
> acknowledge it, and its copy stops.

> `a_quorum_ack_after_the_leaders_fsync_failed_is_held_by_the_followers` -- a
> `Quorum` ack means a majority fsynced the record, and the two followers are
> a majority without the leader. When they sync it before the leader's own
> fsync fails, the publish is acknowledged and the leader's copy stops. With
> the old leader stopped, the new leader holds the record at the acked offset,
> and still does after both followers restart.

> `a_full_disk_fails_the_publish_and_leaves_no_trace` -- a publish whose write
> hits `ENOSPC` is refused as `storage`, `outcome_unknown`; after healing the
> log takes appends again and holds exactly what was acknowledged, before and
> after a restart.

> `a_single_failed_write_does_not_stop_the_log` -- unlike a failed fsync, one
> failed write costs one publish and the next is acknowledged.

> `a_quorum_leader_whose_write_fails_does_not_ack` -- a `Quorum` leader whose
> own write fails refuses the publish, and the record appears nowhere after
> healing.

> `a_follower_whose_write_fails_does_not_count_toward_the_majority` -- with
> one follower's disk full a `Quorum` publish is still acknowledged; with both
> it times out as `quorum_timeout`, `outcome_unknown`.

All three files are read only when their variable is set. The harness sets
them for every broker it starts and writes them only to inject a fault. A
release build without `fault-injection` compiles all three seams out and
ignores their files.

#### Voter changes

`WithholdVoter { to, voter }` holds a Raft voter change open. Every broker
gets the same line in its withhold file (`FELIX_RAFT_WITHHOLD_FILE`), so
whichever broker leads the group sends `to` no membership entry that has
`voter` among its voters. Entries after that one are held back too, since a
member takes entries in order. An append cut down to nothing fails as
unreachable, and openraft retries it until the fault is healed.

A seat move changes one voter at a time, so with the grown voter set kept
from enough members it is written on the leader and never committed. That is
the window `raft_shards/window.rs` kills the old leader and the destination
in. Slowing a member's fsync cannot hold it open: the group storms on its
vote saves and elects no one.

The leader counts what the fault did, by member:
`felix_broker_raft_fault_withheld_total{to}` for each append it cut, and
`felix_broker_raft_fault_change_delivered_total{to}` for each append that
carried such a voter change whole and was acknowledged past it. A test waits
on both to know the window is open. Like the partition, the harness checks
that the broker binary carries the code before it writes the file.

#### Older and newer brokers

`Cluster::set_node_env` changes one broker's `ClusterConfig::node_env`
before a `restart_node`. That is how a test runs a mixed fleet: in a debug build,
`FELIX_TEST_FLEET_FEATURES` replaces the fleet features a broker reports
(comma-separated; empty for a broker that predates them), so one broker can
play an older build and then be restarted as an upgraded one. A release build
ignores it and reports what it implements.

In a debug build, `FELIX_TEST_PRE_VOTE_GATE` names a file that holds a
broker's election pre-votes: while it exists, a follower standing for election
dials the voters and waits before it asks them, and logs "holding the pre-vote
at the test gate" once per round. A test that creates the file before the
leader dies and deletes it once two candidates have logged that line sends
their pre-votes out together. A release build ignores it.

> `a_fleet_feature_turns_on_only_when_finalized` -- every broker reports a
> feature and the gate stays shut; one broker is rolled back, which works,
> and finalizing is refused while it serves. Upgraded again, the feature is
> finalized and every gate opens; after that the old build is refused, and
> the upgraded one rejoins with the gate open.

`ClusterConfig::joint_fence` turns joint fences on. A broker used to report
`joint_fence` once `FELIX_INTERNAL_ELECTION` was on, so every broker offered
`ELECTION`, and `Cluster::start` finalizes the feature with the rest, after
`generation_start` and `majority_ack`, before it returns. It needs a debug-build broker, since a
release build ignores `FELIX_TEST_FLEET_FEATURES`.

## The failover demo

```bash
task cluster:failover              # or -- --pace 0.5 to slow it down
```

Starts three brokers with a shard replicated three ways, publishes under
`Quorum`, kills the broker that acknowledged those records, and reads the whole
stream back from the broker that took over. It also publishes *through* the
failover, with a client configured with exactly one broker address. It asks
that broker who else is there, and reconnects to one of them on its own.

It fails loudly rather than narrating past a problem: a record acknowledged
before the kill that is not readable afterwards ends the demo with an error.

Two things in its output look like defects and are not, and it says so:
several `harness-probe` records (one per broker, published at startup to prove
the cluster can serve) and, sometimes, one duplicated record. That is
`publish_at_least_once`, which resends after a failure it cannot prove was not
applied.

## Watching it

A recording of the three-pane demo is on the docs site:
[Demo: Cross-broker Publishing](https://docs.getfelix.dev/demos/cross-broker-cluster/).
Embedded as video rather than an animated GIF, because the same 45 seconds of terminal
output would be tens of megabytes as a GIF, and could not be paused on the line
that matters.

## Running it hands-free

Two ways, depending on whether you want the three-panel view.

```bash
task cluster:demo         # ONE pane, drives itself, narrated headings
task cluster:demo:tmux    # THREE panes: cluster, subscriber, publisher
```

`cluster:demo` runs the whole sequence in a single process: the cluster comes
up, a subscriber attaches to the owner, a record is published through a broker
that does *not* own the shard, then through the one that does, then a burst
across all of them. Records arriving at the subscriber are indented with an
arrow so they read as a separate voice from the publisher's lines. `--pace 0`
runs it flat out, which is what a test wants; the default leaves room to narrate.

`cluster:demo:tmux` does the same thing across three real panes, which reads
better on camera. It needs `tmux`, and `PACE=6 task cluster:demo:tmux` slows it
down to narrate over.

The tmux version ends with two bursts rather than one: six records sent one at a
time, which arrive in order, then twenty-four sent twelve at a time, which do
not. Both prefixes are distinct (`seq-`, `par-`) so the subscriber's panel shows
which is which. The second burst is the interesting one. It makes visible that
concurrent publishes through different brokers have no relative order, which is
a property worth showing rather than a defect worth hiding. Both wait on `owners` rather than `nodes` to decide
the cluster is up: `nodes` only reads the session file, so a file left by a
previous cluster satisfies it immediately and the pane then talks to a control
plane that is gone.

## Running the tests

They are `#[serial]`. Each starts three broker processes, and a two-core CI
runner asked to start nine at once starves them all. The first symptom is a
readiness timeout that looks like a bug in the broker rather than in the test
setup. Serial runs also narrow the window in which two clusters can be handed
the same ephemeral port.

A broker that exits during start-up is started again, up to three times, with
fresh ports. Port selection is inherently racy (a port is probed, released, and
only then handed to the child), so losing it is a retry rather than a cluster
failure. A broker that fails every time is genuinely misconfigured and is
reported with its exit status and the tail of its own log, which is the
difference between "lost a port" and "the control plane refused this identity".

Broker output goes to `broker.log` in each node's data directory rather than
being discarded, so that reason exists to be quoted.

### Raft shards

`tests/raft_shards.rs` runs durable stream shards on per-shard Raft
(the only engine), and so do the Kafka and MQTT failover tests in
`tests/failures` whose names end in `on_a_raft_shard...`. They return at once unless
`FELIX_TEST_RAFT_SHARDS=1` is set; CI runs them in their own job. The default
broker build includes the Raft engine.

Raft is the only shard engine, and the harness starts every broker and the
control plane on it. `FELIX_TEST_SHARD_ENGINE=hybrid` panics: the hybrid
cannot start (`docs/hybrid-retirement.md`). Unset or `raft` runs Raft, and the
tests that need unbuilt Raft work skip with a reason. A cluster starts new,
so the control plane finalizes the new-cluster fleet features at the first
registration; `ClusterConfig::upgraded_fleet` picks otherwise explicitly. On Raft, `Cluster::wait_for_replication` waits for
the member that leads the stream's shard 0 (each broker's `shard_inspect`
answer carries its member's role, leader and log index) and for a majority of
the group to hold the log through the leader's last entry. A test that skips
on Raft prints its reason to stderr without `--nocapture` and to the job
summary when `GITHUB_STEP_SUMMARY` is set, so a green Raft run can be told
from a skipped one. A test that fails on Raft for work not built yet skips
with `skip_on_raft_until(issue, reason)`, naming the issue that tracks it.
CI runs every suite on Raft, which gates a merge. It no longer runs any on the hybrid.

```bash
cargo build -p felix-broker-service --bin felix-broker
FELIX_TEST_RAFT_SHARDS=1 cargo test -p felix-cluster --test raft_shards
FELIX_TEST_RAFT_SHARDS=1 cargo test -p felix-cluster --test failures -- on_a_raft_shard
```

A cluster with any Raft broker gets a Raft control plane too, unless
`ClusterConfig::control_plane_engine` names one: a broker refuses a control
plane whose identity names another engine, and a Raft group forms only on a
target the control plane stores, which a hybrid control plane never does.

Build the broker without the feature again before running the other cluster
tests. In CI the `cluster-raft` job ("Cluster tests (Raft shards)") does
both steps on every code change. It reports and does not gate a merge yet.

`Cluster::start` normally waits for every replicated shard's leader to
report its replicas to the control plane. A cluster whose brokers run Raft
skips that wait: a Raft shard reports none, and the start still waits for a
publish to be accepted.

A Raft start waits last for the first hand-overs. The broker that forms a
group leads its first term and then hands over to the broker placement
names ([per-shard-raft.md](per-shard-raft.md), "Leaders follow placement").
Until that lands, `Cluster::owner` names a broker that does not lead yet, the
leader a test reads can move, and a publish sent during the election is
refused as not ready. So `Cluster::start` calls
`Cluster::await_raft_leaders_placed` (60 s) and fails, naming the shard, if a
hand-over does not land (#3157). A test about the hand-over itself sets
`ClusterConfig::pending_raft_hand_overs` to start without the wait. A stream
made later with `Cluster::create_stream` is not covered: call
`await_raft_leaders_placed` once it is placed.

`Cluster::create_stream` creates a stream on a running cluster and waits for
nothing. A test that needs a shard placed on fewer brokers than its stream
asks for starts with no streams, creates one, and steps placement itself:
`a_short_placement_acknowledges_nothing` starts one broker and creates a
stream of three replicas.

The data directory is a temporary one and goes with the cluster. Set
`FELIX_TEST_CLUSTER_LOG_DIR` to keep the logs: at teardown each cluster copies
its brokers' logs to `<dir>/<test>/cluster-<n>/<node>.log`, where `<test>` is
the test's name with `::` written as `__`. The control plane runs inside the
test process and has no log of its own, so the harness also installs a
subscriber writing it to `<dir>/controlplane-<test binary>.log`. Every cluster
is kept, not only failing ones, because a test that returns `Err` has dropped
its cluster before anything decides it failed. CI sets the variable, keeps the
test output, and uploads only the folders of the tests libtest reported as
failed, with their binary's control-plane log, as the `failed-cluster-logs`
artifact.

## Shard starvation

`crates/testing/felix-cluster/tests/scale` checks that a broker busy with
hundreds of shards still serves a small, latency-critical one on time. It
guards against the failure behind #1760: at felixd's scale, a lease cache's
renewals waited longer than the lease TTL while every broker stayed up, no
leader changed and nothing was logged at ERROR. (felixd is a workload runner
built on Felix that keeps its leases in a Felix cache.) Five causes were found:

- Each broker's replication driver ships at most 16 shards at a time (its
  pass slots), and it kept giving those slots to the same busy shards (#1794).
- A follower's request to a broker could wait on a control-plane read, which
  held up every other request on the same broker-to-broker connection (#1791).
- The fences a leader sends to confirm a read waited behind the fences of newly
  promoted shards on that connection (#1796).
- On Raft, opening each new shard's copy synced its directory, copy file and
  log on a runtime worker, one shard after another. Every task queued on that
  worker, the peer transport's included, waited out the fsyncs, and the
  canary's reads, a heartbeat round each, took 2 to 2.8 s (#3032).
- On Raft, a cache group's core shared a thread with stream groups being
  opened, and answered the read's heartbeats late (#3470). Cache groups got
  threads of their own, but only where stream groups had them, and those
  start at eight cores. On the 4-core CI runner the lease cache was back on
  the broker runtime, and reads took up to 2.7 s (#3577).

The test starts three brokers with the fleet features felixd finalizes and a
one-shard `Quorum` cache with three replicas, `leases`. A canary renews four
keys in it the way felixd renews a lease: a conditional put on the version it
last wrote, with a 6 s TTL, every 2 s, then a read back. For 12 s the cluster is
otherwise idle, for comparison. Then the test creates single-shard
`Quorum` streams with three replicas through the control plane's API, 16 at a
time, and appends to the first 96 every 50 ms from the moment each exists.
After the last create the appends go on for a while longer.

```mermaid
sequenceDiagram
    participant T as test
    participant C as canary (4 keys)
    participant B as brokers
    T->>B: start, finalize features
    loop every 2 s, throughout
        C->>B: put_if(version, TTL 6 s), then read
    end
    Note over T,B: 12 s idle, for comparison
    T->>B: create N streams, 16 in flight
    T->>B: append every 50 ms to the first M
    Note over T,B: hold, appends continue
    T->>T: check loaded latencies against the bounds
```

It fails when:

- **A lease lapsed.** A renewal was refused because the entry had expired, or
  the read after it found the key gone.
- **A renewal under load took too long.** The bound is per variant: 4 s on the
  per-PR run and 2 s on the nightly run (see below). A renewal slower than the
  bound may have landed after the lease it renews ran out.
- **A read under load took over 2 s.**
- **The load never applied.** Fewer than half the appended streams took an
  append, so the canary was not tested under load.

The renewal bounds differ because the variants differ in build. The per-PR
variant runs debug brokers, which keep a 4-vCPU GitHub runner's CPU 90% busy
or more through the load phase. That slows every quorum write, so healthy
renewals there take 0.5 to 2.2 s. Its bound is 4 s, the lease's slack: the 6 s
TTL minus the 2 s renewal interval. The nightly variant runs release brokers
with CPU to spare. Healthy renewals take about 0.33 s, so its bound is 2 s and
the guard is not loosened there.

The 4 s slack holds only when the previous round finished inside its tick.
The canary uses `MissedTickBehavior::Delay`, so a late round pushes the next
one later, and the gap between two renewals can then exceed 2 s. The lapse
check covers that case: it fails the run whenever the cache refuses a renewal
because the entry has expired, whatever the timings were.

Reads stay under 0.4 s on a saturated runner. Starvation looks different: the
canary's renewals and reads time out at 5 to 6 s, several rounds in a row.
Without the #1799 and #1800 fixes, reads queued behind other shards' fences
took 2.5 to 2.7 s. Without the #1801 fix they took 5 to 6 s. On Raft, with
copies opened on a runtime worker, a few reads in each run took 2 to 2.8 s.

The idle samples are printed next to the loaded ones for comparison but are
not judged, because one slow idle sample on a busy runner says nothing about
the load.

| Variant | Streams | Appended | Hold | Build | Where |
| --- | --- | --- | --- | --- | --- |
| `a_lease_cache_renews_on_time_while_shards_are_created_in_bulk` | 600 | 96 | 30 s | debug | every PR, in the cluster job's `rest` suite |
| `a_lease_cache_renews_on_time_at_felixd_scale` (`#[ignore]`) | 1500 | 96 | 60 s | release | nightly, `.github/workflows/scale-nightly.yml` |

`scale-nightly.yml` can also run the per-PR variant on dispatch, with
`variant=per-pr`.

The appended count matters more than the stream count. Starvation needs more
shards with work on one leader than the replication driver's 16 pass slots.
Both variants append to 96 streams, about 32 per leader, twice the slots. At 32
appended (about 11 per leader) a broker without the #1794 fix still passed.

Run them locally with:

```bash
# The per-PR size, on a debug build.
cargo build -p felix-broker-service --bin felix-broker
cargo test -p felix-cluster --test scale -- --include-ignored --nocapture \
  --exact lease_starvation::a_lease_cache_renews_on_time_while_shards_are_created_in_bulk

# The nightly size, on a release build.
cargo build --release -p felix-broker-service --bin felix-broker
cargo test --release -p felix-cluster --test scale -- --include-ignored --nocapture \
  --exact lease_starvation::a_lease_cache_renews_on_time_at_felixd_scale
```

`FELIX_SCALE_STREAMS`, `FELIX_SCALE_APPENDED` and `FELIX_SCALE_HOLD_SECS`
change the size without a rebuild. The nightly workflow takes the same values
as dispatch inputs, plus `variant` (`nightly` or `per-pr`).

### Reading a failure

Every run prints one line, pass or fail, and a failure adds a second. These are
the per-PR size on a broker without the #1794 fix:

```text
lease canary: Load { streams: 600, appended: 96, hold: 30s }: created in 371.4ms; appends 2503 ok, 6661 failed; renewals idle [n=21 p50=6.8ms p99=29.3ms max=29.3ms] loaded [n=31 p50=63.9ms p99=5.2s max=5.2s] bound 4.0s; reads idle [n=21 p50=4.5ms p99=6.1ms max=6.1ms] loaded [n=31 p50=17.6ms p99=6.0s max=6.0s] bound 2.0s; 4 lapse(s)
the lease canary failed: 4 lease(s) lapsed: lease-0 renewal 14 (gone on the read after it), lease-3 renewal 14 (gone on the read after it), lease-2 renewal 14 (gone on the read after it), lease-1 renewal 14 (gone on the read after it); 8 of 31 renewals under load took over 4.0s, the slowest 5.2s; 8 of 31 reads under load took over 2.0s, the slowest 6.0s
```

Requests give up after 5 to 6 s, so a slowest sample of 5 to 6 s means
requests that waited about as long as a lease lives.

`idle` is the quiet phase and `loaded` everything sent after the first create. A
failure adds the problems and each broker's `quorum wait timed out` warnings.
Those name the shard that waited and two counters: `driver_scan` is how many
times the leader's replication driver has scanned its shards, and
`shard_last_scan` is the scan that last gave this shard a pass. A gap of
hundreds of scans with both followers caught up means the shard never got a
pass slot, which is the #1794 shape. Long waits with no such gap point at the
peer lanes (#1791, #1796) or at the leader's apply. Failed appends are not
judged: a stream still being placed refuses for a while.

A failed nightly run opens an issue labelled `scale-nightly`, or comments on
the open one, with the summary line; the next green run closes it. Its
`scale-logs-*` artifact holds every broker's log.

## Fault campaigns

`felix_cluster::history` runs clients against `Quorum` streams and a `Quorum`
cache while a nemesis
kills, pauses and partitions brokers at random, and with
`RandomNemesis::all_faults` also injects the link, clock and disk faults
above through `Cluster::inject`. It then checks the recorded history for lost,
duplicated, reordered, phantom and failed-but-present writes, and for stale
cache reads. The campaign has
a `Fault` type of its own (`history::Fault`): a fault with its target chosen,
built from this crate's `Fault` values. See
[the history checker](history-checker.md).

One of its faults, `ElectWithoutControlPlane`, tests leader election among
replicas. It needs the `replica_election` feature, so only
`RandomNemesis::election()` picks it, and the campaign then starts brokers
with election on. The fault waits until the chosen leader's shards have a
caught-up replica, calls `crash_control_plane`, then `kill_node`s the
leader. While the control plane stays down, the campaign waits up to 20s for
another broker to log opening each of those shards at a later generation and
take a probe. Healing may `start_node_unready` the killed broker first, then
calls `recover_control_plane` and waits for the broker. The campaign also
reads every broker's log for the shards each one opened, so the checker can
fail a run where two brokers opened one shard at the same generation. The
whole sequence is in "Elections without the control plane" in the history
checker doc. On Raft brokers the campaign reads leadership from each
member's own report rather than placement and broker logs; "Liveness" in the
history checker doc says how.

## The conformance suite

`crates/testing/felix-cluster/tests/conformance.rs` runs one set of assertions against
**both** a single broker and a three-node cluster. That equivalence is the
claim being tested: a client must not be able to tell how many brokers there
are, or which one it connected to.

Scenarios live in `scenarios.rs` and are parameterised by which broker the
publish goes through: the owner, or one that is not. A scenario that a
deployment cannot express (a non-owner, on a single node) reports `Skipped` and
says so in the log; it is never quietly run against the owner, which would look
like coverage while asserting nothing.

Everything goes through the client-facing API. A test that reached into broker
internals could not distinguish a correctly routed publish from one the wrong
broker handled locally, which is the failure the suite exists to catch. The
`delivery` scenario checks the forward counter on the ingress broker before
waiting for the record, because a broker that served the publish itself delivers
to its own subscribers and looks correct from any single vantage point.

Failures name the ingress broker, the owner, the shard, and the generation:

```
a non-owner handled the publish locally instead of forwarding it
  (ingress=broker-0 owner=broker-2 shard=t1/ns/orders/0 generation=0)
```

## The stale-ownership window, and what closes it

Ownership reaches a broker through its watch, so between the control plane
writing an assignment and the old owner reading it, that broker still believes
it owns the shard. Two mechanisms keep that from becoming acknowledged-write
loss, one per way a shard can change hands.

An **unplanned** change (the leader is gone) is fenced by the lease: the
control plane grants the next generation only after the old one's lease has
lapsed with a margin, and the old leader stopped serving before that by its
own clock.

A **planned** change (the leader is alive and the shard is moved) is fenced
by the assignment. The old owner is told to stop (`state: draining`) at a new
generation, stops serving the shard the moment its watch delivers that, and
reports once its log has stopped growing; the successor is named only after
that report. In between, writes to the shard are held until the cut-over and
then sent to the new owner. `move_shard`
drives exactly this, and `a_moved_shard_converges_on_the_new_owner` asserts the
old owner ends up forwarding to the new one; `tests/routing/rebalance.rs` asserts that
nothing acknowledged across the move is lost.

## Using it from a test

```rust
let cluster = Cluster::start(ClusterConfig::default()).await?;
let (owner, non_owner) = cluster.owner_and_non_owner("orders").await?;
cluster.publish_via(&non_owner, "orders", payload).await?;
```

To read back what a broker holds, use `Cluster::whole_replay_on` (or
`whole_replay_of_shard`), not a loop over `next_event` that stops at the first
thing that is not an event. A broker that is still settling can end a replay
part way through the history: a follower refused its read index, a leader whose
term is not open yet. It ends the event stream with `shard_moved`, and the
client is meant to resume. The records read up to then are a prefix, and a test that asserts on
them reports acknowledged records as lost when none were (#3112).
`replay::drain` returns an error for a subscription that was lost or ended, and
`whole_replay_on` starts the replay again until one runs to its end. A helper
that reads until it has the records it wants and retries otherwise is fine as
it is.

`Cluster::metric` reads a counter or gauge from one broker's `/metrics`, and
returns `None` when it was never recorded, which for a counter is the
difference between "zero so far" and "this code path never ran". That
distinction is usually what a cross-broker assertion is making: a publish served
locally by the wrong broker looks exactly like one whose delivery is slow.

Dropping a `Cluster` kills its brokers, so a panicking test leaves nothing
running.
