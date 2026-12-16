- The broker's move hold (#3361). A write that reaches a broker while an
  in-memory shard is between its owner's release and its successor taking over
  is refused as `shard_unavailable` / `moving` at once, with nothing written,
  and the client retries; a forwarded write is no longer held at the owner
  until its routes catch up. `FELIX_SHARD_MOVE_HOLD_MS` and
  `FELIX_SHARD_MOVE_HOLD_MAX` have no effect, and the metrics
  `felix_broker_shard_move_held_total`, `felix_broker_shard_move_hold_seconds`
  and `felix_broker_shard_move_hold_refused_total` are gone. Durable shards
  were never held: their Raft group names the leader.
