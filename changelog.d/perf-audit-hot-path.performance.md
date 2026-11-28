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
