- Work every Raft group on a broker shares no longer waits for one group's thread: heartbeat
  batches and the data root's mark writes run on the broker runtime, and a peer's connection
  list is no longer an async lock. A lease-cache read or renewal no longer waits behind a group
  thread busy with stream shards being created in bulk (#3503).
