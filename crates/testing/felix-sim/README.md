# felix-sim

A deterministic simulation of groups of the per-shard Raft engine. A run starts
three or five members in one process, on tokio's paused clock, with simulated
links between them in place of QUIC. It drives logical clients against the
groups while faults are injected, heals everything, then checks what the
clients saw and what the members ended up holding. Everything comes from a
seed, so a failing seed can be run again. The crate is internal to the Felix
repository and is not published to crates.io.

`docs/simulation.md` has the full design. This page covers how to run it.

## What a run does

Each member is what a broker holds for a Raft shard: a group runtime, the
engine, and a broker core, with one in-memory log per shard. There is no
control plane in a default run. Faults drawn from the seed are a member
isolated, a minority split off, one direction of one link cut, and the leader
of a shard isolated.

The checks cover the client history, at most one leader per term, the read
bound against what a majority holds on disk, acknowledged writes, live
deliveries, the leader lease and recovery after the heal. A run that stops
making progress ends with a `stalled` finding instead of hanging. A seed also
fails when it checked too little to count.

## Modes

Each mode is an environment variable on the same test.

- `FELIX_SIM_CLOCKS=bounded` gives each member timers that run at 0.8x to 1.2x.
- `FELIX_SIM_WIPE=1` stops a member and empties a shard directory or the data
  root. `FELIX_SIM_RESTORE=1` puts back an older copy instead.
- `FELIX_SIM_POWER_LOSS=1` cuts a member's power inside an append.
  `FELIX_SIM_POWER_LOSS=relaxed` does it on streams answered once a majority
  has written, before any fsync.
- `FELIX_SIM_GROUPS=leader` or `durable` runs a consumer group on each shard,
  with claims held in the leader's memory or in the log, and drains it after
  the heal.
- `FELIX_SIM_MAJORITY_CUT=1` also cuts several members at once. Combined with
  `FELIX_SIM_POWER_LOSS=relaxed` it does that on the relaxed streams.

## Running it

Run one seed, with the log:

```bash
FELIX_SIM_SEED=<n> RUST_LOG=info task sim:raft-replay
```

Add a mode variable to the same command to replay a seed in that mode. A
failing seed prints the command that replays it.

Run a batch. `FELIX_SIM_SEEDS` is how many (default 4) and
`FELIX_SIM_SEED_START` is the first (default 1):

```bash
RUSTFLAGS="--cfg tokio_unstable" FELIX_SIM_SEED_START=100 FELIX_SIM_SEEDS=10 \
  cargo test -p felix-sim --test raft_seeds -- --ignored --exact raft_seeds --nocapture
```

`raft_seeds` is `#[ignore]`, so `cargo test --workspace` skips it. A seed takes
a few seconds in a release build and longer in a debug one, so run batches one
at a time on a busy machine.

## Replay

A replay repeats the same faults at the same virtual times and the same client
operations. Built with `--cfg tokio_unstable`, which `task sim:raft-replay`
does, tokio seeds `select!` and the run is the same event for event. A plain
`cargo test` leaves `select!` unseeded, so the interleaving under the faults
can differ.

`task sim:determinism` checks that replay is exact: each seed twice in one
process, comparing the traces event by event, then one seed in two separate
processes, comparing the trace hash each prints. CI runs it on every pull
request, along with the pinned seeds in `tests/raft_seeds.rs`. The nightly
sweep (`.github/workflows/dst-nightly.yml`) runs 2000 seeds a night.
