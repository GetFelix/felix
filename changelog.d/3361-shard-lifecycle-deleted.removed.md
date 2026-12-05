- The broker's shard lifecycle and the stores that opened shards for it are deleted (#3361). The
  Raft engine opens every stream and cache shard, in-memory ones as memory groups, so nothing
  reached the lifecycle on a cluster member. The `felix_broker_shard_phase`,
  `felix_broker_shard_transitions_total`, `felix_broker_shard_stale_events_total`,
  `felix_broker_shard_move_seconds` and `felix_broker_shard_switchover_seconds` metrics went with it.
  A shard `inspect` answer reports the phases `active` and `unassigned` only, and the not-serving
  reasons `not_assigned_here` and `opening` only.
