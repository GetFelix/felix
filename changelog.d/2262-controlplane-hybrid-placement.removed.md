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
