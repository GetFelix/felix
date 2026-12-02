- Both `FelixShardReplicasHalted` alert rules (the Prometheus rules file and the Helm
  chart's) are gone with the hybrid engine (#3415). Alert on `FelixRaftShardStopped`, which
  fires on `felix_broker_raft_shards_stopped_on_storage_error`, instead.
- `FELIX_REPLICATION_REBUILD_MAX_CONCURRENT`, `FELIX_REPLICATION_REBUILD_BYTES_PER_SEC` and
  `FELIX_SHARD_MOVE_BYTES_PER_SEC` are retired (#3415). Nothing reads them. If one is still
  set, the broker logs at start that it is retired and has no effect, and carries on.
- The `felixctl` columns `halted`, `restoring`, `lag_records`, `caught_up` and `drained` are
  gone, matching the API fields removed in #3438.
- The release gate's `engine` input no longer offers `hybrid` (#3396). Only `raft` is offered.
