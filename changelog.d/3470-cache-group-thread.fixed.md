- Raft cache groups run on a group thread of their own, so a lease-cache read no longer waits
  seconds behind hundreds of stream shards being created at once (#3470).
