# Deterministic simulation

The cluster harness ([cluster-harness.md](cluster-harness.md)) runs real broker
processes over real QUIC. That finds bugs, but slowly: a failover takes
seconds of wall time, and a fault that needs a partition to land between two
particular messages may take hundreds of runs to hit. The simulator runs
the members of several Raft shard groups in one test process instead, on
tokio's virtual time, with the links between them and their clocks under the
test's control. Everything a run does, from the faults to the clients'
operations, is drawn from one number, the seed, so a failing seed can be run
again.

It lives in `crates/testing/felix-sim`, and the Raft group simulation is all
of it: Raft (`docs/per-shard-raft.md`) is the only shard engine. A run starts
three or five members, drives clients against them, injects faults for most of
a virtual minute, heals everything, and then checks what the clients saw and
what the members ended up holding. A healthy seed takes a little over one
minute of virtual time and a few seconds of real time in a release build (see
[Running it](#running-it)).

## Running it

Run a batch of seeds:

```bash
cargo test -p felix-sim --test raft_seeds -- --ignored --exact raft_seeds
```

`FELIX_SIM_SEEDS` sets how many seeds (default 4) and `FELIX_SIM_SEED_START`
the first one (default 1). Each seed takes one to ten seconds of real time in
a release build (`--release`), and longer in a debug one. The clock is paused,
so waiting costs nothing, but real work does not: starting a run opens a
durable log for each shard on every member, and every restart opens them
again. The data directories are in memory, so that is CPU work and no disk
work, but the tasks that run between timers still take real time that no
virtual clock skips. Run seeds one at a time on a busy machine.

A run that makes no progress ends instead of hanging. A run still going after
`RaftSimConfig::run_limit` (six minutes of virtual time) ends with a
`stalled` finding that names the step it was in, and the history recorded so
far is still checked
(`crates/testing/felix-sim/src/raft.rs:76` `RaftSimConfig`).

The virtual bound can only end a run that still returns to the runtime now and
then. Work that holds the thread outright, such as a blocking wait that never
returns, would hang the whole test binary. So each run also has a hard bound of
`real_time_limit` (15 minutes of real time): past it, the process prints
`raft seed <n> ran past ...` with the replay command and exits
(`crates/testing/felix-sim/src/run.rs:28` `Deadline`).

When a seed fails, the outcome names it. Replay one seed the way the nightly
sweep runs it with:

```bash
FELIX_SIM_SEED=<n> task sim:raft-replay
```

## Raft groups

The simulation tests the per-shard Raft engine without the broker service
around it. Each member is what a broker holds for a Raft shard: a group
runtime, the engine, and a broker core whose stream is bounded by the engine's
read bound. Each shard has one in-memory log per member. Links between members
are simulated. Outside the disk modes there is no control plane in the run, so
everything it shows holds with the control plane down, and no member restarts.

Faults, drawn from the seed and healed one at a time: a member isolated, a
minority split off, one direction of one link cut (a request that never
arrives, or one that is handled and whose answer is lost), and the leader of a
shard isolated. Unless a config turns it off
(`RaftSimConfig::leader_change`), a leader is isolated once early so every
seed moves leadership.

Clients publish through the engine on the member they believe leads (the one
claiming leadership at the highest term), and sometimes on another member,
which must refuse. Readers pick any member, pass the read barrier the broker
runs before a replay (a leader's lease or read-index round, or the leader's
read index on a follower), then read the member's log up to its read bound.
A read the barrier refuses is not recorded, so the history checker runs with
`exact_tails` on and reports a read that missed an acknowledged record. Every
publish error is recorded as unknown.
Every member's broker also has a live subscriber on each shard. Publishers
exist only on the member that leads, so a subscriber sees what its member
fans out while it leads.

What a seed checks:

- The history checker, over what the clients saw and a final read taken from
  the leader after the writers stop. Every list is checked as acknowledged by
  a majority, whatever the stream's level, because a Raft shard acknowledges
  at commit: an acknowledged write that is missing, or a read that saw
  records the final log does not hold, fails the seed.
- At most one member leads a term. Sampled once a second, so a leader that
  comes and goes between two samples is not seen.
- A member's read bound never goes back, and never passes what a majority of
  members holds on disk. Also sampled once a second. A member counts toward
  the majority only when its log holds the same record (same term, same
  payload) at that offset and it reports having fsynced that far. A deposed
  leader's own flushed tail does not count.
- When a member acknowledges a write, its log holds that value at the
  acknowledged offset, below its read bound, and a majority holds the same
  record fsynced, counted the same way.
- A record handed to a live subscriber comes in offset order and is in the
  final log at its offset. The subscriber also checks the member's read bound
  at delivery, but the broker's commit hold reads the same bound, so that
  check cannot disagree with the hold. The final log comparison is the one
  that counts.
- Within 30 seconds of the heal every shard has a leader that acknowledges a
  write, no member refuses a read, and every member serves the same records.
- Nothing is injected after the heal, so a shard whose final read comes from
  a later term than the write after the heal must have got there by a
  placement hand-over: a member asked to hand a term since then to the
  broker placement names, and that broker leads. Any other new term is an
  election in a healthy group and fails the seed. The hand-over itself is
  expected. Placement names a leader per shard (shard `n` on member
  `n mod members`), and a leader moved off it by a fault hands back once
  the placed member has caught up and settled, as
  [Leaders follow placement](per-shard-raft.md#leaders-follow-placement)
  says.
- A member opens a shard for writes only in a term Raft elected it in, once
  that term's blank entry is committed. Each member's broker records every
  open the engine reports, so none is missed. At the instant of the open, a
  majority must have flushed an entry of that term. After the final read, no term
  may have two openers, the watch must not have seen another member lead an
  opened term, and the final log must hold an entry of every term opened
  before it was read: a leader writes its blank entry first, so a committed
  blank leaves its term in the log for good
  (`crates/testing/felix-sim/src/raft/opens.rs:45` `Opens`).
  The members keep running until the run ends, so a placement hand-over can
  open a later term after the read. That open is held to the other rules but
  not to a log read before it existed
  (`raft_seed_1_opens_after_the_final_read`). This is a safety
  check, not a wait: a committed entry missing from the log a leader serves
  is lost. The finding names the member the log was read from, the term it
  led, and the members whose logs still hold an entry of the missing term. It
  also gives each member's last term and index and whether it led at read
  time, so a hand-over between the opens and the read shows. A log that cannot
  be read to its end is a finding of its own, and that shard's terms are not
  judged, so a failed read never looks like a missing entry. A term some
  member still holds was cut off or read from a leader that was behind; a term
  no member holds is gone from every disk.
- A member writes at a term only once its broker's hook answered that term's
  start. The engine serves a term (`RaftShard::open_term`) only after the
  hook answers, as it does for the broker service, whose hook brings the
  stream to the committed tail first. Each member's hook here takes the
  service's paths, drawn from the seed: it waits for the member's earlier
  ends of the shard to finish and sometimes for the earlier leader to see
  its term end, takes a few milliseconds or a few seconds, and answers
  `false` if the term ended meanwhile. Every publish and group read checks
  the term it is served at against that start's answer, so a term started
  twice needs its own `true` each time
  (`a_term_is_served_only_once_its_hook_answers`,
  `hooks_stall_on_an_earlier_end`). The run summary counts the starts that
  stalled and the ones refused.
- At most one member passes the leader lease check for a shard at one
  instant. A member that passes it may acknowledge a write on its own log and
  serve a read with no round. Every member is read in one step, before every
  write and once a second. A run whose skewed timers are further apart than
  the lease is sized for (the lease on the slowest clock outlasting
  `election_max` on the fastest) does not judge the lease
  (`crates/testing/felix-sim/src/raft/terms.rs:22` `lease_judged`).
- After the final read, every member's log agrees on the term of every entry
  below its read bound, blank and membership entries included. An entry put
  back below a copy's base carries no term and is not compared.
- A shard that went through more terms than the run's faults explain (two per
  fault, plus two) is printed as a warning, never a failure. It points at an
  election storm, which no other check catches
  (`crates/testing/felix-sim/src/raft/terms.rs:94` `burned`).

A seed also fails when it checked too little: no leader change, no shard
opened in a second term, no member ever passing the lease check on a run that
judges it, or fewer than 500 live deliveries, 1000 acknowledged writes, 150
reads or 4 faults (`crates/testing/felix-sim/tests/raft_seeds.rs:35` `MIN_DELIVERIES`).

### A failed flush

A run can fail one flush on one member (`RaftSimConfig::failed_flush`), half
the time on a shard's leader. The log that flush was for is poisoned
(`docs/durable-storage.md`, "A failed fsync poisons the log"), and that
member's copy of one shard stops for the rest of the run, since no member
restarts. The run then also checks that:

- the stopped copy's group reports that it stopped, and the member no longer
  has the shard open;
- every shard still gets a leader that acknowledges a write, so a group whose
  leader stopped elected another;
- the member's copies of the other shards serve the same records as everyone
  else. The stopped copy is left out of that comparison.

`a_failed_flush_stops_one_copy_and_the_group_carries_on` runs two seeds
this way. The stopped copy coming back needs a restart, which the run does
not have.

A broker that sees a poisoned log rewrites the run record of every data root
it holds, so a crash after it takes a new storage id. The members of a
simulation, and the tests of one binary, share a process, so under the `sim`
feature each simulated root keeps that state for its own member until its next
power cut. Without that, one run's failed flush made every later power cut in
the process rotate copies. `a_failed_flush_leaves_a_later_runs_power_cuts_alone`
runs the two in that order.

### Disk faults

`FELIX_SIM_WIPE=1` and `FELIX_SIM_RESTORE=1` open every
member the way a broker does: its data root through the restore gate
(`open_root`), and each shard directory as a copy (`open_copy`), so the first
voters are the copy ids the directories were given. Some faults then stop a
member, change its disk, and start it again a few seconds later:

- `FELIX_SIM_WIPE=1` empties one shard directory, or the whole data root.
- `FELIX_SIM_RESTORE=1` puts back a copy of one shard directory, or of the
  whole data root, saved while the member ran at least 8 seconds before
  (`crates/testing/felix-sim/src/raft.rs:188` `RESTORE_AGE`). That is older
  than a log mark can trail its log, so the copy is outside the window
  `docs/per-shard-raft.md` names under "What this does not catch".

The run also plays the control plane. Each second it takes every running
member's root sequence, as a heartbeat would, and hands it back to the gate
when that member next starts. A restored root is behind that copy, so it gets
a new storage id. It also tells each shard's leader a target naming the
member every broker holds now (the leader asks the brokers), which is how a
rotated copy becomes a voter.

A fault waits up to 20 seconds until every copy of the shards it touches is
a voter, so a seed never replaces a majority's copies of one shard. A fault
that waited longer is skipped and the history says why. A run with no disk
fault yet takes one in each round from its second. On top of the checks
above, a seed fails when:

- a wiped copy keeps its copy id;
- a restored copy keeps its copy id with fewer entries than it had flushed 7
  seconds before it stopped, which its log mark covers;
- a copy the fault did not touch rotates.

A stopped or replaced copy counts toward a majority for the records it had
flushed when it stopped, read from its log as it stopped, until its new
copy has flushed that far. A follower flushes a record before it learns the
record is committed, so its read bound can trail what it acknowledged. The
credit stops at the lower of the flushed index the member reported and its
log's durable end once stopped, so a record no majority flushed is still
reported. A disk-mode seed that never wiped or restored a directory checked
too little, and the failure lists the faults it skipped. A read bound is
checked against the same member's earlier bounds only within one start.

`a_majority_wipe_stalls_its_shard_and_loses_nothing` wipes one shard's
directory on a majority at once. No copy may then vote under its old id, so
the shard has no leader for the rest of the run, and the test expects that
stall and no lost record. Re-forming the group is an operator step the run
does not have yet (#2350).

### Damaged state files

A Raft log keeps its last purged id in `raft-purged`, and a group keeps its
snapshot in `raft-snapshot`. Neither can be rebuilt from the log, so the open
refuses a file that does not decode (`docs/storage-format.md`). The tests in
`crates/testing/felix-sim/src/raft/damage.rs` trim and purge a group of
durable streams (`RaftSimConfig::durable_streams`), stop a follower and damage
each file: cut short or one byte too long, a flipped checksum or body bit,
reserved bytes set, a raised version (those two with a correct checksum). The
follower must refuse to start and name the file, whatever the damage, and
start again on the file as written. Flipping any single bit of either file
must also fail the open. After a refusal, emptying the shard directory brings
the copy back from its peers at the same floor they serve from.

### Power cuts

Four modes cut members' power. They open members as the disk faults do, and
each start also writes a run record as a broker does (`run_state::begin`), so
a cut of a relaxed run comes back under a new storage id. The Raft log always
fsyncs on commit. What changes is when a write is answered:

| Mode | Environment | What happens |
| --- | --- | --- |
| `raft-power-loss` | `FELIX_SIM_POWER_LOSS=1` | Some rounds cut one member's power. The cut lands inside the member's next log append, or after two seconds with none in flight, so the append comes back torn. Writes are answered at the commit. |
| `raft-relaxed-power-loss` | `FELIX_SIM_POWER_LOSS=relaxed` | The same cuts on a relaxed run: streams are `Quorum` on `Periodic`, so a write is answered once a majority has written it, before any fsync. |
| `raft-majority-cut` | `FELIX_SIM_MAJORITY_CUT=1` | The cuts of `raft-power-loss`, and once or twice a run two members or a majority lose power in the same instant. |
| `raft-majority-cut-relaxed` | `FELIX_SIM_POWER_LOSS=relaxed FELIX_SIM_MAJORITY_CUT=1` | The cuts of `raft-relaxed-power-loss`, and one cut of two members or a majority in the last third of the faults. |

A cut at a random instant would almost never find an append in flight, because
a simulated sync takes no time. So the cut is armed and lands inside the next
append to one of the member's log segments, or after two virtual seconds with
no append in flight (`crates/testing/felix-sim/src/power.rs:8` `APPEND_WITHIN`). Earlier batches in that segment may still be unsynced, as
under group commit, and the segment may be new, with its header unsynced. In
the same instant:

1. The device keeps what a power loss would leave
   ([The filesystem](#the-filesystem)), and the append in flight never comes
   back whole. Its size reached the disk in full or only in part, but at
   least one byte past where it began, and each 512 B sector of its data
   arrived or did not, at least one not when the size is whole. A missing
   sector can sit before one that arrived, which is where recovery has to
   tell a torn tail from corruption inside the log.
2. The member stops in the same instant: its peers hear nothing more from it,
   and an answer it would give after the cut counts as unknown. Anything it
   writes after the cut is lost.
3. The data directory becomes what the device held, and the member starts
   again one to four seconds later on it.

Like the other disk faults, a cut waits for every shard to heal first, and a
cut member is credited with what it had flushed until its copy has it again.
Clients in these seeds pad each record to between 1 and 4 KiB, so an append
spans several sectors, and a read checks the padding, so a record with
damaged bytes shows up in the history as one nobody wrote
(`crates/testing/felix-sim/src/payload.rs`). On top of the checks above, a
seed fails when:

- a member that kept its copy id has lost a record it had flushed before the
  cut. This is what catches a log that answers before its fsync;
- a cut of a run that answers only synced writes rotates a copy, or a cut of
  a relaxed run keeps one (`docs/per-shard-raft.md`, "Group and member identity");
- recovery opens the segment a cut tore and does not repair its tail. The
  storage records each segment whose torn tail it repairs under the simulated
  directory (`sim_fs::torn_tails_repaired`). A segment that came back without
  its name, or with nothing past where the append began, or with only whole
  records of the append, has nothing to repair and is not held to it;
- a shard answers a write sent after a relaxed cut of a majority.

The history checker is unchanged in every mode. A relaxed write answered on a
written majority must survive any cut of a minority. The one loss
`docs/per-shard-raft.md` allows a `Quorum` stream on `Periodic` is a majority
of copies each losing their unsynced tail. Those copies come back under new
ids and cannot vote, so the shards close instead, with no leader until a
re-form. That is what a relaxed cut of a majority must do: the run
reads no final log of a closed shard and expects no leader for it, and
nothing else is excused. A write answered while only the cut members held it
is then never read back, so the checker cannot tell whether it survived.

In the relaxed modes the check made when a write is answered asks only what a
written-majority answer promises: the answering member's log holds the
write. It need not be committed or fsynced yet. Each seed prints a
line of how many members were cut (together and alone), how many cuts left a
torn tail, how many of those recovery repaired and how many copies rotated. A
seed with no cut, or in a majority mode none of several members at once,
checked too little.

`ignored_flushes_are_caught_by_power_loss` runs `raft-power-loss` on members
whose log segments ignore their flushes (`sim_fs::ignore_segment_flushes`), so
the logs answer writes the device does not hold. The seed must fail.

### Clock skew

`FELIX_SIM_CLOCKS=bounded` (`Clocks::Bounded`) gives each member timers that
run at its own rate, 0.8x to 1.2x (`crates/testing/felix-sim/src/raft.rs:1069` `timers`). The engine reads no clock except its timers, so this is all that
clock skew can do to it. Without the variable the timers agree. There are no
wall clock steps and no unbounded mode. A run whose rates are so far apart
that the lease outlasts a follower's promise does not judge the lease check,
as above.

## Replaying a seed

The pinned seeds, `raft_seed_1`, `raft_seed_2_with_skewed_timers`,
`raft_seed_2_with_wipes` and `raft_seed_1_with_restores`, with
`raft_seed_1233_with_power_loss` and `raft_seed_920_with_majority_cuts`, run
in CI's `Simulator determinism` job through `task sim:determinism`. A few more
seeds run in CI's non-blocking `sim-seeds` job. They need `--cfg
tokio_unstable` to replay (see below), so the workspace tests skip them. A
failing seed prints its whole outcome: mode, faults, counts, terms led and
every finding. The batch is ignored by default. It runs every seed and lists
the ones that failed:

```bash
RUSTFLAGS="--cfg tokio_unstable" FELIX_SIM_SEED_START=1 FELIX_SIM_SEEDS=20 \
  cargo test -p felix-sim --test raft_seeds -- --ignored --exact raft_seeds --nocapture
```

Built with `RUSTFLAGS="--cfg tokio_unstable"`, a seed replays its run event
for event, so a failing seed fails the same way when you run it again. The
seed fixes the member count, the faults and their times, the link delays and
what the clients do. It also fixes three things that would otherwise change
from run to run:

- openraft's election timeouts. openraft draws them from its runtime's
  random generator. The shard groups use tokio's runtime with that one
  generator swapped: while the simulation thread holds a seed
  (`crates/server/felix-replication/src/raft/draws.rs:48` `seed_timers`),
  every draw comes from a stream derived from it. `seed_timers` exists only in
  test builds (the `testing` feature), so a broker cannot set one and draws
  as before.
- The order the node ticker visits groups in, which is by shard.
- Storage work that a broker hands to tokio's blocking threads. The run
  installs the simulated clock, so that work runs as tasks on the
  simulation's own thread. Only work sent through
  `crates/server/felix-common/src/blocking.rs:30` `spawn` moves; a bare
  `tokio::task::spawn_blocking` still runs on a real thread and finishes in
  real time, so the run then depends on how fast the machine is. A coverage
  build is slower than a plain one, and saw interleavings the plain build
  did not. `run_seed` counts the threads its runtime starts, which on a
  current-thread runtime are the blocking pool's, and a run that started one
  fails with a finding (`a_run_hands_no_work_to_real_threads`).

Without the flag tokio's `select!` is not seeded. The faults and the client
plan still repeat, but the run under them can differ. The crate's own unit
tests that run a whole seed (`every_power_mode_cuts_and_passes` and the
others in `crates/testing/felix-sim/src/raft/tests.rs`) are built without it
in the workspace test and coverage jobs, so a failure there names a seed that
will not replay the run.

To replay an interleaving like that, `RaftSimConfig::runtime_seed` seeds
`select!` with a number of its own instead of the run's seed.
`raft_runtime_seeds` (ignored) runs seed `FELIX_SIM_SEED` with majority
relaxed cuts once per runtime seed, `FELIX_SIM_RUNTIME_SEEDS` of them from
`FELIX_SIM_RUNTIME_SEED_START`, and lists the ones that failed. Runtime seeds
76 and 94 under seed 1 are pinned in `raft_seed_1_opens_after_the_final_read`:

```bash
RUSTFLAGS="--cfg tokio_unstable" FELIX_SIM_RUNTIME_SEED_START=0 FELIX_SIM_RUNTIME_SEEDS=200 \
  cargo test -p felix-sim --test raft_seeds -- --ignored --exact raft_runtime_seeds --nocapture
```

Each run prints a trace hash: one number over the faults, every operation,
every delivery, the final reads and the findings
(`crates/testing/felix-sim/src/raft.rs:348` `trace_hash`). Two runs with the
same hash were the same run. This test runs each seed twice and shows the
first event that differs (`crates/testing/felix-sim/src/run.rs:9` `first_difference`):

```bash
RUSTFLAGS="--cfg tokio_unstable" FELIX_SIM_SEED_START=1 FELIX_SIM_SEEDS=4 \
  cargo test -p felix-sim --test raft_seeds each_raft_seed_runs_the_same_twice -- --exact --nocapture
```

`task sim:determinism` runs that check, the pinned seeds, and then one seed in
two separate processes to compare their trace hashes, which catches anything
that differs from process to process but not between two runs in one.

Not covered yet, because each needs a broker that serves a Raft shard: a
subscriber that follows a shard from one leader to the next,
reads after a restart, and the whole-cluster history campaign in
`history.yml`. Nor are the engine's read index (`confirm_read`) and a stale
read served by a member that has fallen behind another.

### Consumer groups

`FELIX_SIM_GROUPS=leader` or `durable` (`RaftSimConfig::groups`) runs a
consumer group on each shard beside the publishers, with claims held in the
leader's memory or in the log. Two clients per shard poll mostly the leader,
sometimes another member, and ack most records, nack some, extend some and
let a few lapse, while the usual faults move the leader. After the heal and
once the writers stop, each group is polled through its leader and acked
until nothing is owed or in flight, and the run records its dead letters. The
history checker's rules 23 to 26 then judge the polls and settles
([history checker](history-checker.md)). A run without the variable draws what
it did before groups.

The reader is the broker's own `RaftGroups` over each member's engine, as the
service builds it, and each member's write fence does for groups what the
service's does: a term is served once the member has applied its own term's
first entry, `RaftGroups::step_down` runs when the member loses the term (its
trackers and leader-held claims go), and `RaftGroups::hand_over` runs before a
planned transfer. `RaftOutcome::group_fence` counts those calls. The fence is
a small copy of the service's `Lead` bookkeeping, since the service crate is
not a dependency of the simulation. About one clean poll in ten is aimed at a
leader that was deposed, which has to refuse it, so a read index that stopped
refusing shows in a run with no knob. The run's group seeds report how many
records the no-regress rule could judge (`regress_coverage`), and a run that
judged too few counts as having checked too little.
`RaftSimConfig::stale_group_leader` serves polls from a
member's applied state with no read index, which hands a deposed leader's
stale records out again; a test shows rule 24 reports it.
That run polls one
record at a time and asks the cut-off leader once its successor serves the
group, since a deposed leader can only hand out first deliveries (a redelivery
writes, and cannot commit).
`RaftSimConfig::forget_claims_mid_term` drops a leader's trackers while its
term lasts. A `leader` group then hands records out again in the same term,
which rule 25 reports; a `durable` group keeps its claims in the log and
passes.

## The nightly sweep

`.github/workflows/dst-nightly.yml` runs 2000 seeds every night at 01:13
Pacific, the same seeds each night, so a red night replays as it is. It builds
the `raft_seeds` test once, in release with `--cfg tokio_unstable` as `task sim:raft-replay`
does, and hands it to shards that each run a range of seeds two at a time
through `scripts/sim-sweep.sh`.

The first 2000 seeds run in `raft` mode. Each night also runs 250 seeds in
each opt-in nemesis, a window that moves 250 seeds a night, so eight nights
cover seeds 1 to 2000 in every mode.

| Mode | What it adds |
| --- | --- |
| `raft` | The default faults ([Raft groups](#raft-groups)). |
| `raft-clocks` | The same with skewed timers. |
| `raft-wipe`, `raft-restore` | Members stopped and a shard directory or data root wiped, or put back from an older copy. |
| `raft-power-loss`, `raft-relaxed-power-loss` | One member's power cut at a time, answered at the commit or on a written majority ([Power cuts](#power-cuts)). |
| `raft-majority-cut`, `raft-majority-cut-relaxed` | The same, and several members lose power at once. |

A seed runs through `scripts/sim-sweep.sh`, one process per seed, on the
`raft_seeds` test binary.

A failing seed is sorted by its log:

| Kind | What it is | Effect |
| --- | --- | --- |
| Real bug | A history violation, a group finding, a seed that exercised too little to count, or a crash. | Fails the shard. A scheduled run opens an issue labelled `dst-nightly`, which a green night closes. |
| Tracked stall | Only the `stalled` finding. | Listed apart in the summary. Fails nothing. |

Each line in the run summary gives the seed, its categories and the exact
command that replays it, for example
`FELIX_SIM_CLOCKS=bounded FELIX_SIM_SEED=412 task sim:raft-replay`. A seed's
categories are `history`, `stalled`, `group` (any other group finding),
`too-little` (it exercised too little to count) or `crash`.

A real bug runs once more to say whether it repeats; a stall does not,
because the run is exact and a stall takes minutes. The logs of failing seeds are in the
`sim-sweep-<mode>-<first seed>` artifacts.

For the release gate, start the workflow by hand (Actions, "Simulation sweep
(nightly)", Run workflow). The inputs are:

| Input | Meaning | Default |
| --- | --- | --- |
| `first` | The first seed. | 1 |
| `seeds` | How many seeds per mode. | 2000 |
| `shards` | Jobs per mode, lowered to `seeds` when larger. | 50 |
| `modes` | Modes from the table above (comma separated), `all` (`raft`, `raft-clocks`, `raft-wipe`, `raft-restore`) or `raft-disks` (`raft-power-loss`, `raft-relaxed-power-loss`, `raft-majority-cut`, `raft-majority-cut-relaxed`). | `raft` |
| `parallel` | Jobs running at once, 1 to 20. | 4 |

`modes` `all` with 2000 seeds is 200 jobs (the limit is 256), and a job takes at most 50 seeds. Repeated modes count once. Dispatched runs queue behind each other. The gate is no
real bugs in any mode; a stall is listed and fails nothing.

Timing: a seed that passes takes a few seconds to a minute in a release build,
and one that stalls waits out the watchdog, up to eight minutes. A shard of
40 seeds (a nightly default-mode shard) or 50 (an opt-in one) therefore takes
minutes when the seeds pass, and at worst 160 or 200 minutes if every seed
stalls. Each job has a 240 minute limit, under the runners' 6 hours.

## What runs for real and what is simulated

The code under test is the real Raft engine, group runtime, storage log and
broker core. Only the edges are swapped out, each at a seam that already
existed or that costs a release build nothing:

| What | Real broker | Under simulation |
| --- | --- | --- |
| Peer network | QUIC with mTLS | `Wire`, an in-memory `RaftTransport` |
| Timers and deadlines | tokio time | tokio time, paused and advanced by the test |
| Lease and wall clocks | `felix_common::clock` | the same functions, reading the simulation's virtual time |
| Data directory | files on disk | `felix_storage::sim_fs`, in memory |
| Control plane | its own process, over HTTP | none; the disk modes play the parts a member needs |
| Clients | QUIC connections | direct calls into the engine and the broker core |

### The filesystem

Each simulated member's data directory lives in memory. Storage reaches the
disk through one module (`crates/server/felix-storage/src/fs.rs`), and with
felix-storage's `sim` feature a path under a directory the simulator
registered (`sim_fs::register_root`) goes to an in-memory tree instead of the
OS. Every other path stays on disk, so tests that share a build with the
simulator still use real files. A release broker is built without the feature
and calls `std::fs` directly.

Nothing in memory costs real time or holds a file descriptor, so opening the
shards of a run and restarting them after a cut does not wait on the disk.

The tree keeps two copies of everything, because that is what a power loss
needs:

- Files hold their current bytes (the page cache) and their durable bytes,
  as of the last `sync_data` or `sync_all` of that file. Preallocation
  reserves space and leaves the length alone, as `fallocate` does.
- Directories hold their current entries and their durable entries, as of
  the last flush of that directory. A create, rename or unlink is only
  durable once its parent is synced, so the missing `sync_dir` after a rename
  is something the model can catch.

`crates/server/felix-storage/src/sim_fs.rs:45` `crash` replaces the tree with
what a power loss at that moment would leave. It follows the rules of the
Linux power-loss observer used by the storage tests
(`crates/server/felix-storage/src/io/power_loss.rs`):

- Each file keeps its durable bytes. Each unsynced 4 KiB page then arrives
  whole, arrives torn on a 512 B sector, or does not arrive.
- A length change can reach the disk without the data it covers, which then
  reads back as zeros.
- A directory change that was not synced may or may not stick, per name.
- A rename is one change: its two names, even in different directories, come
  back together, either as before the rename or as after it, and unsynced
  renames are kept oldest first. Syncing either directory commits it, along
  with the directories it moved into, as a filesystem journal does. A file
  replaced by a rename comes back with the bytes of its last flush. A create
  made before a rename that is lost can still stay (a temporary file next to
  the old file), and a create or unlink of a name after a kept rename gets its
  own choice. A directory removed or replaced after a rename is not brought
  back when the rename commits. A file synced through a handle after its
  unlink commits the unlink, so the name does not come back. One whose unlink
  is lost comes back with the bytes of its last flush, without any writeback
  that happened before the unlink. The Linux observer pairs renames within one
  directory only.
- Renames are kept in order, but creates and unlinks of different names are
  not ordered against each other. POSIX allows that. ext4 and xfs journal all
  metadata in order, so the model can leave states those filesystems would not.
- A tree where everything was synced comes back unchanged.

`crates/server/felix-storage/src/sim_fs.rs:72` `arm_power_cut` is
the version the nemesis uses. It waits for the next append to a log segment,
tears that append as described under [Power cuts](#power-cuts), and fixes what
the device holds at that moment. Its `on_cut` callback runs inside the write,
to stop the member, and is told which segment it tore. `sim_fs::reboot` then
puts the device's contents in place. `sim_fs::cut_power` cuts at once instead,
and `sim_fs::torn_tails_repaired` lists the segments recovery repaired.

The same seed gives the same result: listings are in name order and the model
uses no clock and no OS randomness. Handles opened before a crash are cut off
from the new tree, as they would be from a rebooted disk.

What it leaves out:

- Only files, directories, and the flushes above are modelled. There are no
  permissions, timestamps, links, symlinks or file locks.
- A file on disk and a file in memory cannot be renamed into each other.
- Flushes are exact. Real storage can also complete a write that was in
  flight when the flush started; the observer's "adversarial capture" has no
  counterpart here because a simulated flush is instant.
- The machine does not reboot. The run state records the boot a run started
  in, and a restart after a real power loss sees a new one. The simulator
  cannot fake that, so the cuts are made only on logs that fsync on commit,
  or on a relaxed run that expects its copies to rotate.

### The peer network

The engine reaches peers only through the `RaftTransport` trait. Each member
sends through its own `Wire` (`crates/testing/felix-sim/src/raft/net.rs`),
which takes a delay of 200 microseconds to 5 milliseconds each way from the
seed, hands the request to the target's group runtime, and hands back the
answer. Faults are set per directed link:

| Fault | What the caller sees |
| --- | --- |
| A cut link | The request is dropped, and the caller gets an `Unreachable` refusal. |
| A cut return link | The target handles the request and the answer is dropped, so the caller gets the refusal after the work is done. |
| A stopped member | Nothing reaches it and nothing it sends arrives, whatever a heal does. |

It does not model the QUIC listener's limits or its codec: the requests are
handed over as values.

### Time

Deadlines, backoffs and the engine's timers read tokio's clock, so pausing it
pauses them. With a paused runtime, tokio jumps the clock forward whenever
every task is waiting, so a run that waits out minutes of timeouts takes far
less real time.

Leases are measured on `felix_common::clock::boottime`, which is not tokio's
clock, so the simulator installs its own with
`felix_common::clock::sim::install`
(`crates/testing/felix-sim/src/clock.rs:23` `install`). From then on the
clock functions read the simulation's elapsed time, with wall time counted from
a fixed date so every run sees the same timestamps. The hook exists in debug
builds and under the `felix-common/sim` feature. A plain release build does not
have it. The reader is a plain function over a thread local, so parallel tests
each see their own clock.

Skew is the one thing not read from that clock: see [Clock skew](#clock-skew).
