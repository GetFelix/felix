---
title: "Demo: Local State Divergence"
---

## What this shows

This demo shows what an at-most-once feed costs a consumer that keeps state,
and how that consumer recovers.

Consumers keep a local copy of a config keyspace, built from a change stream
on an in-memory stream that drops on overflow. One consumer stalls briefly and
changes are dropped for it. Its copy is now wrong for much of the keyspace, and
on its own it would stay wrong. Its subscription ends with
`SubscriptionDropped`, so it knows: it subscribes again, reloads its copy from
the source of record, and ends up correct, without slowing the publisher or the
other consumers.

Run it alongside [Slow-consumer Isolation](/demos/slow-consumer-isolation/). That
demo shows one of Felix's strengths; this one shows what it costs and how a
consumer pays it.

## Why this exists

For an event feed, a dropped message means a consumer missed one update. For a
consumer maintaining a local copy of state, a dropped message means its local
copy is wrong, and if nothing tells it so, it stays wrong. Until
`subscription_dropped`, an in-memory stream told it nothing, and this demo
showed the stalled consumer ending the run with most of its keys permanently
wrong. The report still shows how many keys were wrong when the consumer was
told, which is the divergence it would have kept.

An in-memory stream has no offsets, so the consumer cannot resume where it
left off; it reloads instead. State that has to be exact without a reload
belongs on a log-backed cache, whose retained `cache_watch` starts from current
values and resumes by offset, or on a durable stream, which resumes from the
last offset handled. See
[How state synchronization fits the delivery semantics](/getting-started/what-felix-is-for/#how-state-synchronization-fits-the-delivery-semantics).

`lossy_mode_tells_the_stalled_consumer_so_it_can_reload` asserts that the
stalled consumer is told, that its copy was wrong when it was, and that every
consumer is correct once everything settles. `lossless_mode_converges_every_consumer`
asserts the blocking configuration converges.

## Notes

- Starts an in-process broker and QUIC server on a random local port, with one
  in-memory stream.
- Default workload is a **control-plane change feed**: 2,000 keys at 400 changes/sec,
  not a firehose. The low rate matters; see *Why the rate is low* below.
- Key churn is Zipf-skewed. A handful of keys change constantly; most rarely do.
- Publishing **stops** when the stall ends, then consumers are given time to drain
  before anything is measured. Without the reload, what is wrong then would stay
  wrong.
- A consumer told of a drop subscribes again before it reloads, so nothing
  published in between is missed. Each change carries a version, so a change it
  gets twice is applied once.

## Architecture

```mermaid
flowchart TD
    P["Publisher<br/>owns the authoritative keyspace<br/>emits (key, version, value)"]
    C1["consumer-1<br/>local copy"]
    C2["consumer-2<br/>local copy"]
    C3["consumer-3<br/>local copy<br/>stalls, then resumes"]
    D["Diff every local copy<br/>against authority[]"]

    P -->|"QUIC change stream"| C1
    P -->|"QUIC change stream"| C2
    P -->|"QUIC change stream"| C3
    C1 --> D
    C2 --> D
    C3 --> D

    classDef healthy fill:#0f766e,stroke:#2dd4bf,color:#ffffff
    classDef degraded fill:#b91c1c,stroke:#ef4444,color:#ffffff
    class C1,C2 healthy
    class C3 degraded
```

## Run

```bash
task demo:state-divergence
# or
cargo run --release --manifest-path demos/state-divergence/Cargo.toml
```

## Configuration flags

| Flag | Default | Meaning |
| --- | --- | --- |
| `--rate N` | `400` | Changes published per second |
| `--keys N` | `2000` | Size of the config keyspace |
| `--consumers N` | `3` | Consumer count; must be at least 2 |
| `--payload N` | `64` | Payload bytes |
| `--queue-capacity N` | `512` | Subscriber queue depth (the broker default) |
| `--duration N` | `4` | Seconds per phase; a run is 5 phases |
| `--mode M` | `both` | `lossy`, `lossless`, or `both` |
| `--no-tui` | off | Plain text instead of the terminal UI |

## Expected output (sample)

```
  at-most-once (production defaults)
    2388 changes published

    consumer-1    applied     2388   state CORRECT
    consumer-2    applied     2388   state CORRECT
    consumer-3    told of dropped changes 1 time(s), 592 keys wrong when told, reloaded
    consumer-3    applied     1044   state CORRECT  <- stalled mid-run

  lossless (block at every checkpoint)
    2387 changes published

    consumer-1    applied     2387   state CORRECT
    consumer-2    applied     2387   state CORRECT
    consumer-3    applied     2387   state CORRECT  <- stalled mid-run
```

The stalled consumer applied fewer than half the changes, and 592 keys were
wrong when its subscription ended. It reloaded and settled correct. The sample
is from `--duration 2`; the default run is longer and publishes more.

## Why the rate is low

Twelve keys at 20,000 changes/sec show **zero** permanent divergence, despite
dropping 120,000 events. At that ratio every key is rewritten thousands of times
a second, so any missed update is overwritten by a correct one almost
immediately.

Churn heals divergence, but only under an unrealistic workload. A control-plane
config feed is thousands of keys changing a few hundred times a second, where
most keys are touched rarely and a missed update can stand indefinitely. The
defaults reflect that.

It also shows where the damage concentrates. Hot keys repair themselves, so what
survives is mostly cold keys: authorization policy, certificate rotation,
residency rules. Those are the ones you would least want to be wrong about
without knowing.

## The lossless column is not the answer

Configuring every checkpoint to block does eliminate divergence, and it is a
legitimate deployment choice. But it converges only by letting the slowest consumer
throttle the publisher and therefore every other consumer. That is exactly the
trade-off [Slow-consumer Isolation](/demos/slow-consumer-isolation/) measures.

The lossy column converges without that trade-off because the consumer is told
and can reload. That needs somewhere to reload from. When there is none, publish
the changes to a durable stream and resubscribe from the last offset handled, or
keep the keyspace in a log-backed cache and use a retained `cache_watch`, which
delivers current values first and names the offset to re-watch from when it
falls behind.

## How to extend

- Raise `--rate` or lower `--keys` to watch divergence shrink as churn repairs it.
- Lower `--queue-capacity` to make the stalled consumer start missing sooner.
- Ignore `SubscriptionDropped` in `scenario.rs` and resubscribe without reloading
  to see the divergence stay.
- Add a second stalling consumer to check whether their surviving keyspaces differ.
  Two consumers can be wrong about *different* keys, which is worse than both being
  stale in the same way.
