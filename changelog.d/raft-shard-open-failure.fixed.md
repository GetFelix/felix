- A Raft shard that cannot open is reported, not only logged (#4017). The open
  counts in `felix_broker_shard_open_failures_total`, the new gauge
  `felix_broker_raft_shards_open_failed` says how many still fail, and
  `felixctl inspect shard` shows the copy as `failed` with the error.
  `inspect shard` also shows the error of a copy a storage error stopped.
- A Raft shard that cannot open is tried again less and less often, up to once a
  minute or ten times what the open took, at most ten minutes (#4017). Reading a large damaged log
  on every pass held up the broker's other shards.
